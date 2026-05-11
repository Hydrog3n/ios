// SPDX-FileCopyrightText: Nextcloud GmbH
// SPDX-License-Identifier: GPL-3.0-or-later

import Foundation
import NextcloudKit

actor NCUploadPipeline {
    static let shared = NCUploadPipeline()

    private let maxPreparing = 2
    private let maxUploading = NCBrandOptions.shared.numMaximumProcess

    private var preparingOcIds = Set<String>()
    private var uploadingOcIds = Set<String>()
    private var isFilling = false
    private var isStopped = false

    // MARK: - Public API

    func trigger() async {
        isStopped = false
        await fillPreparationSlots()
    }

    func uploadTaskStarted(ocId: String) async {
        preparingOcIds.remove(ocId)
        uploadingOcIds.insert(ocId)
        await fillPreparationSlots()
    }

    func uploadTaskFinished(ocId: String) async {
        uploadingOcIds.remove(ocId)
        await fillPreparationSlots()
    }

    func stop() {
        isStopped = true
        isFilling = false
    }

    // MARK: - Private

    private func fillPreparationSlots() async {
        guard !isFilling else { return }
        isFilling = true
        defer { isFilling = false }

        // Note: does not subtract active downloads from the cap (unlike NCNetworkingProcess).
        // Task 6 will add download awareness once regular upload dispatch is removed from NCNetworkingProcess.
        while !isStopped &&
              preparingOcIds.count < maxPreparing &&
              (preparingOcIds.count + uploadingOcIds.count) < maxUploading {
            let isWiFi = NCNetworking.shared.networkReachability == NKTypeReachability.reachableEthernetOrWiFi
            let reserved = preparingOcIds.union(uploadingOcIds)

            guard let metadata = await NCManageDatabase.shared.getNextUploadCandidateAsync(
                excluding: reserved,
                isWiFi: isWiFi
            ) else {
                break
            }

            preparingOcIds.insert(metadata.ocId)

            Task {
                await self.prepareAndStart(metadata)
                await self.preparationFinishedIfNotStarted(ocId: metadata.ocId)
            }
        }
    }

    private func prepareAndStart(_ metadata: tableMetadata) async {
        await _prepareAndStartImpl(metadata)
    }

    func _prepareAndStartImpl(_ metadata: tableMetadata) async {
        let extractedMetadatas = await NCCameraRoll().extractCameraRoll(from: metadata)

        guard !extractedMetadatas.isEmpty else {
            await NCManageDatabase.shared.deleteMetadataAsync(ocId: metadata.ocId)
            return
        }

        for extracted in extractedMetadatas {
            guard !isStopped else { break }
            // Auto-upload: check remote existence before uploading
            if extracted.sessionSelector == NCGlobal.shared.selectorUploadAutoUpload {
                let existsResult = await NCNetworking.shared.fileExists(
                    serverUrlFileName: extracted.serverUrlFileName,
                    account: extracted.account
                )
                if existsResult == .success {
                    await NCManageDatabase.shared.deleteMetadataAsync(ocId: extracted.ocId)
                    continue
                } else if existsResult.errorCode != 404 {
                    continue
                }
            }

            // Phase 1: skip E2EE and chunk uploads — handled by NCNetworkingProcess
            guard !extracted.isDirectoryE2EE, extracted.chunk == 0 else {
                continue
            }

            let ocId = extracted.ocId
            await NCNetworking.shared.uploadFileInBackground(metadata: extracted) { task in
                guard task != nil else {
                    Task { await NCUploadPipeline.shared._cleanupPreparingSlot(ocId: ocId) }
                    return
                }
                Task {
                    await NCUploadPipeline.shared.uploadTaskStarted(ocId: ocId)
                }
            }
        }
    }

    // Called from taskHandler closure — cannot be private
    func _cleanupPreparingSlot(ocId: String) async {
        preparingOcIds.remove(ocId)
        await fillPreparationSlots()
    }

    private func preparationFinishedIfNotStarted(ocId: String) async {
        if preparingOcIds.contains(ocId) && !uploadingOcIds.contains(ocId) {
            preparingOcIds.remove(ocId)
        }
        await fillPreparationSlots()
    }

#if DEBUG
    var preparingCount: Int { preparingOcIds.count }
    var uploadingCount: Int { uploadingOcIds.count }

    func _testInsertPreparing(ocId: String) {
        preparingOcIds.insert(ocId)
    }
#endif
}
