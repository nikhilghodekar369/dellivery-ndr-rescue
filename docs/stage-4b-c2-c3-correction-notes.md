# Stage 4B-C2/C3 verification corrections

This package incorporates the four source-level corrections identified by the independent Node 24 review:

1. **Rev 4 lock audit:** the STOP/HUMAN_TAKEOVER path intentionally locks in-flight `operation_attempts` after the relevant `outbox_events` rows and before later message/reminder slots. The existing lock-order assertion now includes `operation_attempts` at that point rather than removing the lock. The attempt lock is needed to atomically classify/cancel an attempt before dispatch or preserve suppression after dispatch.
2. **C1 mapper compatibility:** `toIsoOrNull` now treats both `null` and `undefined` as absent, so older C1 mock rows and nullable DB fields map safely.
3. **External-result typing:** external result queries now use an explicit row shape with `ExternalResultCategory`, timestamp and nullable transport fields.
4. **Lint:** removed the unused `msgRes` binding while preserving the max-attempt message update.

## Verification status

These corrections have not yet been rerun under Node 24 in this environment. The local runtime here is Node 22.16 and project dependencies are unavailable. Please rerun the same isolated Node 24 suite, typecheck and lint commands used in the independent review. Real PostgreSQL migration and concurrency verification remain mandatory before stage approval.
