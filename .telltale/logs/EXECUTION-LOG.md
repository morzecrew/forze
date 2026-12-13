# Execution log

Where building something disagreed with the design for it, written down at the moment it
happened. Nothing here is revised afterwards to agree with what was later settled, and
nothing here has been folded back into an RFC's own text.

Entries are appended, never revised. The decision rows in them are **proposals**: execution
never writes one into an RFC on its own authority. Once the author accepts a row it is
appended to that RFC's decision table citing the entry it came from, and the outcome — every
acceptance and every refusal — is recorded here in a dated table, because a refusal is
written down nowhere else. The RFC's prose still stands as designed; a row that overrides a
section says so, and the section is left alone.

## Classes

| Class | Test | Meaning |
|---|---|---|
| `discovery` | Could not have been known before code existed | Healthy — the RFC was right to be silent |
| `spec-gap` | Could have been known; the RFC was silent or at the wrong altitude | The design process missed something |
| `drift` | The RFC covered it and it was built otherwise anyway | **A defect** |
| `irreducible` | No amount of design settles it | Stop and spike |

---

# Units

Each unit's entries are in their own file under [`execution/`](execution/), unchanged. To find a decision by number, find the unit whose range holds it.

| Unit | Title | Decisions |
|---|---|---|
| 1 | [Skills corpus integrity gates](execution/unit-001-skills-corpus-integrity-gates.md) | D-001 to D-007 |
| 2 | [Skills consolidation](execution/unit-002-skills-consolidation.md) | D-008 to D-010 |
| 3 | [Skills coverage ratchet](execution/unit-003-skills-coverage-ratchet.md) | D-011 to D-014 |
| 4 | [Durable-store tenant resolution](execution/unit-004-durable-store-tenant-resolution.md) | D-015 to D-023 |
| 5 | [RFC 0078 P0 — pickup probes](execution/unit-005-rfc-0078-p0-pickup-probes.md) | D-024 to D-032 |
| 6 | [RFC 0078 P1 — the routed read path](execution/unit-006-rfc-0078-p1-the-routed-read-path.md) | D-033 to D-049 |
| 7 | [RFC 0078 P2 — tightening](execution/unit-007-rfc-0078-p2-tightening.md) | D-050 to D-060 |
| 8 | [RFC 0078 — DuckDB 2.0 adoption](execution/unit-008-rfc-0078-duckdb-2-0-adoption.md) | D-061 to D-076 |
| 9 | [RFC 0077 P3 — surfaces onto ingress](execution/unit-009-rfc-0077-p3-surfaces-onto-ingress.md) | D-077 to D-087 |
| 10 | [RFC 0077 P3 — CLI items](execution/unit-010-rfc-0077-p3-cli-items.md) | D-088 to D-094 |
| 11 | [RFC 0077 P3 — commit ambiguity at every boundary](execution/unit-011-rfc-0077-p3-commit-ambiguity-at-every-boundary.md) | D-095 to D-097 |
| 12 | [RFC 0078 — a DuckLake per tenant (issue #800)](execution/unit-012-rfc-0078-a-ducklake-per-tenant-issue-800.md) | D-098 to D-104 |
| 13 | [RFC 0068 P1 — cross-process grants cache invalidation](execution/unit-013-rfc-0068-p1-cross-process-grants-cache-invalidation.md) | D-105 to D-114 |
| 14 | [RFC 0009 P1 — OIDC completeness](execution/unit-014-rfc-0009-p1-oidc-completeness.md) | D-150 to D-163 |
| 16 | [RFC 0050 P0+P1 — child collection reconciliation](execution/unit-016-rfc-0050-p0-p1-child-collection-reconciliation.md) | D-180 to D-189 |
| 18 | [RFC 0079 P1 — invocation surface on metadata, logs and spans](execution/unit-018-rfc-0079-p1-invocation-surface-on-metadata-logs-and-spans.md) | D-200 to D-209 |
| 15 | [RFC 0078 follow-up — a namespace created after a tenant's first read](execution/unit-015-rfc-0078-follow-up-a-namespace-created-after-a-tenant-s-firs.md) | D-170 to D-175 |
| 17 | [RFC 0028 W4 — route resource policy, split out ahead of W1](execution/unit-017-rfc-0028-w4-route-resource-policy-split-out-ahead-of-w1.md) | D-190 to D-199 |
| 19 | [RFC 0083 P1 — one scrape for every worker of a pre-fork server](execution/unit-019-rfc-0083-p1-one-scrape-for-every-worker-of-a-pre-fork-server.md) | D-210 to D-218 |
| 20 | [RFC 0084 P1 — the generic load core](execution/unit-020-rfc-0084-p1-the-generic-load-core.md) | D-219 to D-232 |
| 21 | [RFC 0084 P2 — operation references from OpenAPI](execution/unit-021-rfc-0084-p2-operation-references-from-openapi.md) | D-233 to D-248 |
| 22 | [RFC 0083 P2 — the minimal collector recipe](execution/unit-022-rfc-0083-p2-the-minimal-collector-recipe.md) | D-250 to D-252 |
| 23 | [RFC 0084 P3 — realtime subscribers, delivery latency and the storm](execution/unit-023-rfc-0084-p3-realtime-subscribers-delivery-latency-and-the-st.md) | D-253 to D-269 |
| 24 | [RFC 0084 P4 — the soak](execution/unit-024-rfc-0084-p4-the-soak.md) | D-270 to D-285 |
| 25 | [RFC 0081 P1 — the gate seam and the local preset's gate](execution/unit-025-rfc-0081-p1-the-gate-seam-and-the-local-preset-s-gate.md) | D-286 |
| 26 | [RFC 0081 P2 — `allow_all` is a posture finding](execution/unit-026-rfc-0081-p2-allow-all-is-a-posture-finding.md) | D-287 to D-288 |
| 27 | [RFC 0081 P3 — refusing an unbuildable gate at boot](execution/unit-027-rfc-0081-p3-refusing-an-unbuildable-gate-at-boot.md) | D-289 to D-294 |
| 28 | [RFC 0081 P3 review — deactivation also declares its token lifecycle](execution/unit-028-rfc-0081-p3-review-deactivation-also-declares-its-token-life.md) | D-295 |
| 29 | [RFC 0082 P1 — tenant-held role bindings](execution/unit-029-rfc-0082-p1-tenant-held-role-bindings.md) | D-296 to D-302 |
| 30 | [RFC 0082 P1 review — stores that follow the bound tenant](execution/unit-030-rfc-0082-p1-review-stores-that-follow-the-bound-tenant.md) | D-303 to D-306 |
| 31 | [RFC 0080 P1 — `forze schema` for the durable tables](execution/unit-031-rfc-0080-p1-forze-schema-for-the-durable-tables.md) | D-307 to D-318 |
| 32 | [RFC 0080 P1 review — what the catalog distinguishes, and what the exit codes say](execution/unit-032-rfc-0080-p1-review-what-the-catalog-distinguishes-and-what-t.md) | D-319 to D-331 |
| 33 | [RFC 0080 P2a — the store tables](execution/unit-033-rfc-0080-p2a-the-store-tables.md) | D-332 to D-341 |
| 34 | [RFC 0080 P2a review — partitions, held drops and NULL defaults](execution/unit-034-rfc-0080-p2a-review-partitions-held-drops-and-null-defaults.md) | D-342 to D-349 |
| 35 | [RFC 0080 P2b — `--tenant` and the startup step](execution/unit-035-rfc-0080-p2b-tenant-and-the-startup-step.md) | D-350 to D-354 |
| 36 | [RFC 0080 P2b review — what the startup step reads, and when](execution/unit-036-rfc-0080-p2b-review-what-the-startup-step-reads-and-when.md) | D-355 to D-359 |
| 37 | [RFC 0080 P2c — the framework-owned document tables](execution/unit-037-rfc-0080-p2c-the-framework-owned-document-tables.md) | D-360 to D-371 |
| 38 | [RFC 0080 P2c review — ciphertext columns, registration order and keys](execution/unit-038-rfc-0080-p2c-review-ciphertext-columns-registration-order-an.md) | D-372 to D-377 |
| 39 | [RFC 0079 P2 — the audit trail](execution/unit-039-rfc-0079-p2-the-audit-trail.md) | D-378 to D-380 |
| 40 | [RFC 0039 — the proposal kit](execution/unit-040-rfc-0039-the-proposal-kit.md) | D-381 to D-387 |
| 41 | [RFC 0006 P6 — what the first JSON-mode consumer needs](execution/unit-041-rfc-0006-p6-what-the-first-json-mode-consumer-needs.md) | D-388 to D-392 |
| 42 | [RFC 0080 — what the 0.25.0 pre-release audit found in the startup check](execution/unit-042-rfc-0080-what-the-0-25-0-pre-release-audit-found-in-the-star.md) | D-393 to D-396 |
| 43 | [RFC 0086 P1–P3 — the authentication context, the re-check and TOTP](execution/unit-043-rfc-0086-p1-p3-the-authentication-context-the-re-check-and-t.md) | D-397 to D-406 |
| 44 | [RFC 0086 P5 — passkeys in the identity plane](execution/unit-044-rfc-0086-p5-passkeys-in-the-identity-plane.md) | D-407 to D-414 |
| 45 | [RFC 0086 P4 — the multi-factor login](execution/unit-045-rfc-0086-p4-the-multi-factor-login.md) | D-415 to D-423 |
| 46 | [RFC 0086 P5 — the passkey review rounds and the merge after P4](execution/unit-046-rfc-0086-p5-the-passkey-review-rounds-and-the-merge-after-p4.md) | D-424 to D-427 |
| 47 | [RFC 0086 P6 — passkeys through the kit and the multi-factor login](execution/unit-047-rfc-0086-p6-passkeys-through-the-kit-and-the-multi-factor-lo.md) | D-428 to D-433 |
| 48 | [RFC 0087 P1 — the series contract and the SQLite store](execution/unit-048-rfc-0087-p1-the-series-contract-and-the-sqlite-store.md) | D-434 to D-441 |
| 49 | [RFC 0086 follow-up — the principal lock (#1025)](execution/unit-049-rfc-0086-follow-up-the-principal-lock-1025.md) | D-442 to D-444 |
| 50 | [RFC 0086 follow-up — a passkey enrolled at login in a transaction (#1031)](execution/unit-050-rfc-0086-follow-up-a-passkey-enrolled-at-login-in-a-transact.md) | D-445 |
| 51 | [RFC 0089 P1 — embeddings over any `/v1/embeddings` server (#1046)](execution/unit-051-rfc-0089-p1-embeddings-over-any-v1-embeddings-server-1046.md) | D-446 |
| 52 | [RFC 0090 — durable run admin routes (#1039)](execution/unit-052-rfc-0090-durable-run-admin-routes-1039.md) | D-447 |
| 53 | [RFC 0088 P1 — row-level security on Postgres document routes (#1047)](execution/unit-053-rfc-0088-p1-row-level-security-on-postgres-document-routes-1.md) | D-448 to D-454 |
| 54 | [RFC 0093 — the knowledge factor from the app's own verifier (#1061)](execution/unit-054-rfc-0093-the-knowledge-factor-from-the-app-s-own-verifier-10.md) | D-455 to D-461 |
| 55 | [RFC 0096 P1 — the edge guard (#1062)](execution/unit-055-rfc-0096-p1-the-edge-guard-1062.md) | D-462 to D-571 |
| 56 | [RFC 0097 P1 — a session token with static credentials (#1063)](execution/unit-056-rfc-0097-p1-a-session-token-with-static-credentials-1063.md) | D-471 to D-472 |
| 57 | [RFC 0094 — several WebAuthn relying parties on one authn route (#1064)](execution/unit-057-rfc-0094-several-webauthn-relying-parties-on-one-authn-route.md) | D-473 to D-479 |
| 58 | [RFC 0092 row 28 — the purge of expired sessions (#1065)](execution/unit-058-rfc-0092-row-28-the-purge-of-expired-sessions-1065.md) | D-480 to D-485 |
| 59 | [RFC 0095 P1 — per-source limits on password and passkey logins (#1066)](execution/unit-059-rfc-0095-p1-per-source-limits-on-password-and-passkey-logins.md) | D-486 to D-580 |
| 60 | [RFC 0092 P1 — sealed SQLite documents and counters (#1067)](execution/unit-060-rfc-0092-p1-sealed-sqlite-documents-and-counters-1067.md) | D-504 to D-596 |
| 64 | [RFC 0096 P2 — body caps (#1072)](execution/unit-064-rfc-0096-p2-body-caps-1072.md) | D-581 to D-584 |
| 61 | [RFC 0091 — startup schema checks by default (#1068)](execution/unit-061-rfc-0091-startup-schema-checks-by-default-1068.md) | D-523 to D-598 |
| 62 | [RFC 0089 P2 — rerank over a Cohere-style `/v1/rerank` (#1069)](execution/unit-062-rfc-0089-p2-rerank-over-a-cohere-style-v1-rerank-1069.md) | D-529 to D-597 |
| 63 | [RFC 0097 P2 — a client per storage, with credentials at runtime (#1070)](execution/unit-063-rfc-0097-p2-a-client-per-storage-with-credentials-at-runtime.md) | D-547 to D-601 |
| 65 | [RFC 0095 P2 — the other credential checks (#1074)](execution/unit-065-rfc-0095-p2-the-other-credential-checks-1074.md) | D-585 to D-590 |
| 66 | [RFC 0097 P3 — object storage in a local directory (#1082)](execution/unit-066-rfc-0097-p3-object-storage-in-a-local-directory-1082.md) | D-602 to D-618 |
| 67 | [RFC 0100 P1 — the crypto vocabulary (#1101)](execution/unit-067-rfc-0100-p1-the-crypto-vocabulary-1101.md) | D-619 to D-633 |
| 68 | [RFC 0099 P1 — the crypto call-site census (#1102)](execution/unit-068-rfc-0099-p1-the-crypto-call-site-census-1102.md) | D-650 to D-663 |
| 69 | [RFC 0102 P1 — keyring cache scoping (#1108)](execution/unit-069-rfc-0102-p1-keyring-cache-scoping-1108.md) | D-700 to D-731 |
| 70 | [RFC 0110 P1 — HS256 key ids and password cost checks (#1106)](execution/unit-070-rfc-0110-p1-hs256-key-ids-and-password-cost-checks-1106.md) | D-750 to D-756 |
| 71 | [RFC 0110 P2 — versioned peppers (#1110)](execution/unit-071-rfc-0110-p2-versioned-peppers-1110.md) | D-770 to D-784 |
| 72 | [RFC 0101 P1 — ML-DSA primitives, the native self-test and the cryptography floor (#1111)](execution/unit-072-rfc-0101-p1-ml-dsa-primitives-the-native-self-test-and-the-c.md) | D-800 to D-810 |
| 73 | [RFC 0100 P1 — crypto assurance wiring and the evidence ledger (#1112)](execution/unit-073-rfc-0100-p1-crypto-assurance-wiring-and-the-evidence-ledger.md) | D-830 to D-853 |
| 74 | [RFC 0109 P1 — strict token parse, cookie guards, passkey bounds, OIDC bounds (#1115)](execution/unit-074-rfc-0109-p1-strict-token-parse-cookie-guards-passkey-bounds.md) | D-860 to D-880 |
| 75 | [RFC 0100 P1 follow-up — the keyring reports its evidence (#1116)](execution/unit-075-rfc-0100-p1-follow-up-the-keyring-reports-its-evidence-1116.md) | D-890 to D-898 |
| 77 | [RFC 0110 P3 — the token-entropy floor and its evidence (#1117)](execution/unit-077-rfc-0110-p3-the-token-entropy-floor-and-its-evidence-1117.md) | D-930 to D-946 |
| 78 | [RFC 0102 P2 — data-key budgets and the keyring benchmark (#1119)](execution/unit-078-rfc-0102-p2-data-key-budgets-and-the-keyring-benchmark-1119.md) | D-960 to D-977 |
| 76 | [RFC 0111 P1 — TLS on every outbound leg in the production posture (#1120)](execution/unit-076-rfc-0111-p1-tls-on-every-outbound-leg-in-the-production-post.md) | D-900 to D-993 |
| 79 | [RFC 0099 P2 — the crypto inventory (#1122)](execution/unit-079-rfc-0099-p2-the-crypto-inventory-1122.md) | D-1000 to D-1028 |
| 80 | [RFC 0104 P1 — the v1 golden fixtures and dispatch by suite (#1125)](execution/unit-080-rfc-0104-p1-the-v1-golden-fixtures-and-dispatch-by-suite-112.md) | D-1050 to D-1062 |
| 81 | [RFC 0105 P1 — resumable sweeps, the envelope census and verify (#1136)](execution/unit-081-rfc-0105-p1-resumable-sweeps-the-envelope-census-and-verify.md) | D-1100 to D-1122 |
| 82 | [RFC 0112 P1 — key-exchange evidence per transport leg, in report mode (#1137)](execution/unit-082-rfc-0112-p1-key-exchange-evidence-per-transport-leg-in-repor.md) | D-1150 to D-1166 |
| 83 | [RFC 0115 P1 — cursor token keys by HKDF, the version marker and the v1 overlap (#1140)](execution/unit-083-rfc-0115-p1-cursor-token-keys-by-hkdf-the-version-marker-and.md) | D-1200 to D-1203 |
| 84 | [RFC 0100 P2 — the strict presets (#1143)](execution/unit-084-rfc-0100-p2-the-strict-presets-1143.md) | D-1250 to D-1256 |
| 85 | [RFC 0103 P1 — one plaintext declaration, a gate at every decoder but Temporal's and Inngest's (#1147)](execution/unit-085-rfc-0103-p1-one-plaintext-declaration-a-gate-at-every-decode.md) | D-1300 to D-1310 |
| 86 | [RFC 0107 P1 — signing ports, static keysets, the local signer and FZKF v2 (#1145)](execution/unit-086-rfc-0107-p1-signing-ports-static-keysets-the-local-signer-an.md) | D-1350 to D-1361 |
| 87 | [RFC 0108 P1 — a declared security floor, checked when the crypto module is built (#1142)](execution/unit-087-rfc-0108-p1-a-declared-security-floor-checked-when-the-crypt.md) | D-1400 to D-1403 |
| 88 | [RFC 0109 P2 — the ML-DSA signer, its verify path and the migration runbook (#1144)](execution/unit-088-rfc-0109-p2-the-ml-dsa-signer-its-verify-path-and-the-migrat.md) | D-1450 to D-1457 |
| 89 | [RFC 0111 P2 — brokers, storage, the Socket.IO backplane and SageMaker meet the transport floor (#1146)](execution/unit-089-rfc-0111-p2-brokers-storage-the-socket-io-backplane-and-sage.md) | D-1500 to D-1509 |
| 90 | [RFC 0091 row 14 — built `Deps` carry their providers' startup checks (#1148)](execution/unit-090-rfc-0091-row-14-built-deps-carry-their-providers-startup-che.md) | D-1550 to D-1552 |
| 91 | [RFC 0109 row 14 — two authn modules share one source limit (#1150)](execution/unit-091-rfc-0109-row-14-two-authn-modules-share-one-source-limit-115.md) | D-1600 to D-1602 |
| 95 | [RFC 0110 P3 — the strict presets judge the token floor (#1160)](execution/unit-095-rfc-0110-p3-the-strict-presets-judge-the-token-floor-1160.md) | D-1800 to D-1803 |
| 99 | [RFC 0104 P2 — the custom-`Aead` refusal, before the format review (#1161)](execution/unit-099-rfc-0104-p2-the-custom-aead-refusal-before-the-format-review.md) | D-2000 to D-2003 |
