/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

package com.aws.greengrass.shadowmanager.sync.model;

import com.aws.greengrass.shadowmanager.ShadowManagerDAO;
import com.aws.greengrass.shadowmanager.ipc.DeleteThingShadowRequestHandler;
import com.aws.greengrass.shadowmanager.ipc.UpdateThingShadowRequestHandler;
import com.aws.greengrass.shadowmanager.model.ShadowDocument;
import com.aws.greengrass.shadowmanager.model.dao.SyncInformation;
import com.aws.greengrass.shadowmanager.sync.IotDataPlaneClientWrapper;
import com.aws.greengrass.shadowmanager.sync.RequestMerger;
import com.aws.greengrass.shadowmanager.util.JsonUtil;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.iotdataplane.model.GetThingShadowResponse;
import software.amazon.awssdk.services.iotdataplane.model.UpdateThingShadowResponse;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;

/**
 * A component writes several local updates in quick succession, and the cloud's update/accepted echo of an earlier
 * update arrives while later local updates are still queued, so they are merged into a MergedFullShadowSyncRequest.
 */
@ExtendWith(MockitoExtension.class)
class MergedFullShadowSyncRequestTest {
    private static final String THING = "T";
    private static final String SHADOW = "S";
    private static final long TS = 1_700_000_000L;

    @Mock
    ShadowManagerDAO dao;
    @Mock
    IotDataPlaneClientWrapper cloud;
    @Mock
    UpdateThingShadowRequestHandler updateHandler;
    @Mock
    DeleteThingShadowRequestHandler deleteHandler;

    final AtomicReference<SyncInformation> syncInfo = new AtomicReference<>();
    final AtomicReference<ShadowDocument> localDoc = new AtomicReference<>();
    final List<String> cloudUpdates = new ArrayList<>();
    SyncContext ctx;

    @BeforeEach
    void setup() throws Exception {
        JsonUtil.loadSchema();
        ctx = new SyncContext(dao, updateHandler, deleteHandler, cloud);
        lenient().when(dao.getShadowSyncInformation(anyString(), anyString()))
                .thenAnswer(i -> Optional.ofNullable(syncInfo.get()));
        lenient().when(dao.updateSyncInformation(any())).thenAnswer(i -> {
            syncInfo.set(i.getArgument(0));
            return true;
        });
        lenient().when(dao.getShadowThing(anyString(), anyString()))
                .thenAnswer(i -> Optional.ofNullable(localDoc.get()));
        lenient().when(cloud.updateThingShadow(anyString(), anyString(), any())).thenAnswer(i -> {
            cloudUpdates.add(new String((byte[]) i.getArgument(2), StandardCharsets.UTF_8));
            return UpdateThingShadowResponse.builder()
                    .payload(SdkBytes.fromUtf8String("{\"version\":54}")).build();
        });
    }

    private static ShadowDocument doc(String state, long version) throws Exception {
        return new ShadowDocument(("{\"version\":" + version + ",\"state\":" + state
                + ",\"metadata\":{}}").getBytes(StandardCharsets.UTF_8), false);
    }

    private static JsonNode json(String s) throws Exception {
        return JsonUtil.getPayloadJson(s.getBytes(StandardCharsets.UTF_8)).get();
    }

    private void cloudDocIs(String state, long version) throws Exception {
        lenient().when(cloud.getThingShadow(anyString(), anyString())).thenReturn(GetThingShadowResponse.builder()
                .payload(SdkBytes.fromUtf8String("{\"version\":" + version + ",\"state\":" + state
                        + ",\"metadata\":{},\"timestamp\":" + TS + "}")).build());
    }

    /**
     * Writes 1 and 2 were already pushed (cloud v52, v53 / local v6, v7). Write 3 (local v8) and write 4 (local v9)
     * are queued, and the cloud echo of write 1 (update/accepted v52) arrives between them, so the queue holds
     * MergedFull[CloudUpdate(w3), LocalUpdate(echo v52), CloudUpdate(w4)].
     */
    @Test
    void GIVEN_echo_merged_between_local_updates_WHEN_execute_THEN_last_reported_reaches_cloud() throws Exception {
        String syncedState = "{\"reported\":{\"k\":{\"isOn\":false}}}";
        syncInfo.set(SyncInformation.builder().thingName(THING).shadowName(SHADOW)
                .localVersion(7).cloudVersion(53).cloudUpdateTime(TS).lastSyncTime(TS)
                .lastSyncedDocument(("{\"version\":7,\"state\":" + syncedState + "}").getBytes(StandardCharsets.UTF_8))
                .build());
        cloudDocIs(syncedState, 53);
        // local after write 4: reported V, desired removed
        localDoc.set(doc("{\"reported\":{\"k\":{\"isOn\":true}}}", 9));

        CloudUpdateSyncRequest w3 = new CloudUpdateSyncRequest(THING, SHADOW,
                json("{\"state\":{\"reported\":{\"k\":{\"isOn\":true}},\"desired\":{\"k\":null}}}"),
                doc("{\"reported\":{\"k\":{\"isOn\":true}}}", 8));
        LocalUpdateSyncRequest echo52 = new LocalUpdateSyncRequest(THING, SHADOW,
                ("{\"state\":{\"desired\":{\"k\":{\"isOn\":true}}},\"version\":52,\"timestamp\":" + TS
                        + "}").getBytes(StandardCharsets.UTF_8));
        CloudUpdateSyncRequest w4 = new CloudUpdateSyncRequest(THING, SHADOW,
                json("{\"state\":{\"desired\":null}}"),
                doc("{\"reported\":{\"k\":{\"isOn\":true}}}", 9));

        RequestMerger merger = new RequestMerger(new DirectionWrapper());
        // same order RequestQueue would produce: w3, then echo merged in, then w4 merged in
        SyncRequest queued = merger.merge(merger.merge(w3, echo52), w4);
        assertThat(queued instanceof MergedFullShadowSyncRequest, is(true));

        queued.execute(ctx);

        // Checking whether w4 is necessary must not advance the sync info to local version 9, or the full sync
        // that follows sees both sides in sync and w3 never reaches the cloud.
        assertThat("cloud updates sent; syncInfo local=" + syncInfo.get().getLocalVersion() + " cloud="
                + syncInfo.get().getCloudVersion(), cloudUpdates, hasSize(1));
        assertThat(json(cloudUpdates.get(0)).at("/state/reported/k/isOn").asBoolean(), is(true));
    }

    /**
     * Every merged request is already in the cloud. Nothing is sent, and the sync info still advances to the
     * latest local version.
     */
    @Test
    void GIVEN_all_merged_requests_unnecessary_WHEN_execute_THEN_sync_info_advances_without_cloud_update()
            throws Exception {
        String syncedState = "{\"reported\":{\"k\":{\"isOn\":false}}}";
        syncInfo.set(SyncInformation.builder().thingName(THING).shadowName(SHADOW)
                .localVersion(7).cloudVersion(53).cloudUpdateTime(TS).lastSyncTime(TS)
                .lastSyncedDocument(("{\"version\":7,\"state\":" + syncedState + "}").getBytes(StandardCharsets.UTF_8))
                .build());
        localDoc.set(doc(syncedState, 9));

        CloudUpdateSyncRequest w8 = new CloudUpdateSyncRequest(THING, SHADOW,
                json("{\"state\":" + syncedState + "}"), doc(syncedState, 8));
        CloudUpdateSyncRequest w9 = new CloudUpdateSyncRequest(THING, SHADOW,
                json("{\"state\":" + syncedState + "}"), doc(syncedState, 9));

        new MergedFullShadowSyncRequest(THING, SHADOW, new RequestMerger(new DirectionWrapper()), w8, w9)
                .execute(ctx);

        assertThat(cloudUpdates, hasSize(0));
        assertThat(syncInfo.get().getLocalVersion(), is(9L));
        assertThat(syncInfo.get().getCloudVersion(), is(53L));
    }
}
