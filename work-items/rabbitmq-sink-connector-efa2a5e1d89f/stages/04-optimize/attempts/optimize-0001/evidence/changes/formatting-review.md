# Formatting review

The first OpenRewrite dry-run with the Magic attempt's exact 6.46.1 recipe and style found residual changes in four production Java files. Two `runNoFork` passes applied only `RemoveUnusedImports` and `AutoFormat` changes. The final dry-run reported `Applying recipes would make no changes. No patch file generated.`

OpenRewrite emitted three `SourcePositionService` warnings while visiting existing classic `for` loops. The warning is an upstream formatting-tool limitation and did not produce a parse failure or patch in the final run. A separate all-Java scan found no tabs, trailing whitespace, or lines over 120 characters. See `evidence/static/openrewrite-format-dry-run-final.log`, `evidence/static/openrewrite-format-dry-run-after-fixes.log`, and `evidence/static/formatting-whitespace-check.log`.
