# Publication samples

These compact fixtures were extracted from
`outputs/dump/dump_messages_2026-08-25.jsonl`. They retain the real publication
envelope, dataset identity, source PIDs, and one complete data asset per project.
Large descriptive property sets and additional assets were omitted so the
fixtures remain reviewable. The production dump itself is intentionally not
committed.

`obs4mips.json` comes from the Kafka record supplied on 2026-12-07 (topic
`esgf2.production-environment.transactions`, partition 0, offset 549875).
It retains the original obs4MIPs identifiers, PID fields, asset URL, size,
checksum, and timestamps. Chat formatting (bold markers and Markdown links) was
removed; authentication and request identifiers were omitted.
