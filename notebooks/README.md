# Combined open-PR test snapshot — 2026-12-01

`TDR_All_Open_PRs_2026-12-01.ipynb` builds the Python package and headless CLI in a CPU Colab runtime from the same source as the local Mac test app.

The snapshot is commit `360e3e253ae0f99432bd0b6c3611ed713b4ae658`, combining main `8d0d394` with these open PR heads:

| PR | Change | Included head |
| --- | --- | --- |
| #18 | Citation DOI resolution and exports | `df23c2a` |
| #19 | Bounded Croissant test manifests | `b6783dffa2befe5396dca0c3480ac87d884563e0` |
| #20 | Native manifest drag and drop | `1e27a10` |

This integration branch does not merge the PRs into main or publish a release. It does not automatically track later PR updates.

## Mac GUI

The prepared local app is Apple silicon (arm64). Launch that app explicitly; the header identifies it as `integration-pr18-pr19-pr20-360e3e2`.

1. Accept the usage agreement.
2. Without clicking **+**, drag `test-manifests/croissant/saros.analysis-result-nifti-derived.croissant.jsonld` from Finder onto the main window.
3. Confirm the Manifest & Destination dialog opens and shows the Croissant component review. Use the directory picker to choose a fresh output folder on macOS, then click **Fetch Files**. This example downloads a two-record CSV table, not the full SAROS imaging archive.
4. For a public imaging test, use `4d-lung.open-manifest.croissant.jsonld`: one whole DICOM series, about 26 MB source estimate. Drop it onto the main screen, including while a prior download is visible.
5. Try an unsupported file and a multiple-file drop; the dialog should explain the problem without replacing a previously selected manifest.
6. For PR #18, download an appropriate public manifest under `test-manifests/reference-smoke`, then inspect `metadata/references` in the output. The Colab metadata-only test exercises all five sources without imaging transfers or credentials.

See the `test-manifests` READMEs for access restrictions, source provenance and size caveats. One row can represent an entire DICOM series or ZIP. The installed app and test app can use the same saved preferences/credentials, so keep outputs separate; this build does not isolate the application profile.

To reproduce the Mac build from the exact snapshot with Go, Node/npm, Xcode command-line tools, and Wails 2.10.2 available:

```sh
git clone https://github.com/TCIA/data-retriever.git tdr-integration-test
cd tdr-integration-test
git checkout --detach 360e3e253ae0f99432bd0b6c3611ed713b4ae658
npm ci --prefix frontend
make build VERSION=integration-pr18-pr19-pr20-360e3e2
open -n build/bin/TCIA_Data_Retriever.app
```

## Colab

Open the notebook from this branch in Google Colab and connect a CPU runtime. Run setup first. The notebook downloads the Go compiler matching `go.mod`, verifies the compiler archive, builds a headless executable and wheel, installs that wheel, and checks its source-commit metadata. It includes local synthetic package checks, bounded Croissant previews, five-source metadata/citation exports, a small real public download, and an optional manifest upload.

Review the TCIA policy and set the acceptance checkbox before the live tests. Native desktop drag and drop is tested on the Mac, not in Colab. Colab output is temporary unless downloaded or copied elsewhere.

The December 1 build renders the Croissant checklist from local JSON first. Additional details come from dataset-scoped snapshot requests in the background and do not block Fetch Files. Enrichment preserves checkbox selections and component routing. PR #18 also resolves source display names such as `ACRIN-HNSCC-FDG-PET/CT` through their exact canonical snapshot short title.
