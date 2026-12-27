# 0006 Scheduled destinations and hosted compatibility

Accepted 2026-12-27. The Rust server serves a hosted client without a personal Chrome bridge.

Bind each main schedule to a submitted owner inbox source at enqueue. Recheck
the account, sender and eligibility before transport. Keep bot runs on web.
Report the latest visible assistant delivery independently of execution status.
An ambiguous post remains unconfirmed. These choices avoid guessing a recipient
when later messages arrive. An absent verified destination defaults to web.

Return the upstream hosted capability flags and unavailable responses. Use
the existing artifact store for edits and require the original version check.
Retrieve relevant saved notes as bounded, untrusted context for direct requests.
Preserve the existing installed frontend until a separate browser qualification.

Telegram text can span multiple requests. Store a nullable retry time and
a bounded retry counter, the digest of the rendered parts and target, and
the already confirmed provider IDs. Resume only explicit rate-limit refusals
and only if the digest still matches. Limit delays to 15 minutes and retries
to eight. A timeout or crash while sending stays unconfirmed. Existing rows
start with no retry state. No historical message is backfilled by this change.
