# projectData project memory

## Scope and sources

This file applies to work across the projectData family of R packages. For Arrow work, read the companion [implementation specification](projectData-arrow-design.md) before editing. It defines the target API, format matrix, authoring transaction, acceptance tests and manuscript demonstration. Treat those as planned behavior until verified in the checkout.

Use the core adapter vignette to establish the loader contract. Consult the sibling adapters for authoring conventions, placeholder messages, manifest reconciliation and installed-package tests. If the current core contract and the spec disagree, identify the exact mismatch before changing a public interface.

- [Core adapter contract at the design baseline](https://github.com/blaserlab/projectData/blob/1630464b3126047a665f2716aa9cb35b9817d2f9/vignettes/adapters.Rmd)
- [projectData.monocle3](https://github.com/blaserlab/projectData.monocle3)
- [projectData.Seurat](https://github.com/blaserlab/projectData.Seurat)

## Decisions to carry forward

- Core owns the session registry, deferred bindings, collection-aware lookup, explicit name resolution, aliases and provenance. Keep format-specific readers, writers and dependencies in the adapter. Preserve ordinary data access in a mixed collection when an optional adapter is missing.
- Preserve package spelling in code, manifests and documentation. Use `projectData.monocle3`, `projectData.Seurat` and `projectData.arrow`. The Arrow adapter serves general tabular resources. Proteomics is its demonstration use case.
- Keep discovery and validation cheap. Inventory and attachment may inspect descriptors and file metadata. Open a resource on first retrieval, and have aliases share the opened object. Keep the originating collection identifiable when names collide.
- Treat installed data packages as relocatable and read-only. Store relative paths and resolve them against the real resource root. Symlinked R libraries are a supported configuration. Reject paths or nested links that escape the owned resource.
- Multiple adapters can contribute to one manifest. Preserve unrelated records and author-maintained fields. Verify ownership before overwrite, and leave a coherent package after a conflict, failed save or retry.

## Working on projectData.arrow

1. Start inside the standalone adapter. Implement one complete Parquet path first. Save a small fixture, write the manifest, build and install the data package, then retrieve and query it in a fresh R session.
2. Keep the public name consistent across the printable base-R placeholder in `data/`, the owned resource in `inst/extdata/<name>.pdarrow/` and the record in `inst/projectData/manifest.dcf`. Store portable metadata and payload files separately. Serializing an Arrow external pointer would tie the resource to the authoring session.
3. Resolve the access mode during authoring. The dataset loader returns a reusable native Arrow Dataset and declares disk-backed storage. The table loader materializes a native Arrow Table at first access and declares memory storage. Honor the recorded contract on every lookup. Use the spec's matrix for legacy Feather, IPC streams and parser options.
4. Test through both deferred bindings and collection-qualified lookup in an installed mixed package. Assert class, values and timing of I/O. Exercise relocation after removing the authoring source, a symlinked library, and reconciliation of a manifest containing sibling resources.
5. Use small deterministic offline fixtures in routine checks. Keep the full MassIVE-KB build opt-in. Report measured input and output counts and agreement with the independent TSV tally before using the demonstration in the manuscript. The published PSM count is a reference value.

## Reporting and maintenance

Give reproducible test commands and observed results. Identify untested platforms, Arrow versions and optional codecs explicitly. Keep durable, accepted cross-package decisions here, detailed feature requirements in the design spec, and release-specific status in the relevant repository.
