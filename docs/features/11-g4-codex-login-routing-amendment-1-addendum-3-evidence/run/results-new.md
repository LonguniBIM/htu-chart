# DR-002: scan coverage

| Result | codex | Case | Processes started | Command lines scanned | Credential matches | Reviewer exit | Qualified | Stop reason |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | 
| PASS | 0.170.0 | G1a child command line missed, after a renewal | 15 | 14 | 0 | 0 | False | BLOCKED_INFRA: command_line_scan_incomplete: 14 of 15 |
| PASS | 0.170.0 | G1b child command line unreadable, after a renewal | 15 | 14 | 0 | 0 | False | BLOCKED_INFRA: command_line_scan_incomplete: 14 of 15 |
| PASS | 0.170.0 | G1c control: complete coverage | 15 | 15 | 0 | 0 | True | - |
| PASS | 0.179.0 | G1a child command line missed, after a renewal | 15 | 14 | 0 | 0 | False | BLOCKED_INFRA: command_line_scan_incomplete: 14 of 15 |
| PASS | 0.179.0 | G1b child command line unreadable, after a renewal | 15 | 14 | 0 | 0 | False | BLOCKED_INFRA: command_line_scan_incomplete: 14 of 15 |
| PASS | 0.179.0 | G1c control: complete coverage | 15 | 15 | 0 | 0 | True | - |

# DR-004: rehearsal record

Rehearsal cleanup and record published: of the rehearsal launch made in this case. Reviewer created: for the pass.

| Result | codex | Case | Rehearsal cleanup | Record published | Record check of the pass | Reviewer created | Forwarded | Qualified | Stop reason |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | 
| PASS | 0.170.0 | G2a rehearsal cleanup fails after the hash is known | failed: folder_removed | False | refused | False | 0 | False | BLOCKED_INFRA: no rehearsal record |
| PASS | 0.170.0 | G2b record with an empty hash | - | - | refused | False | 0 | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.170.0 | G2c record without a hash | - | - | refused | False | 0 | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.170.0 | G2d record with an invalid hash | - | - | refused | False | 0 | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.170.0 | G2e control: good cleanup, matching hash | good | True | valid | True | 2 | True | - |
| PASS | 0.170.0 | G2f gate without an expected hash | - | - | - | False | 0 | False | no expected hash |
| PASS | 0.179.0 | G2a rehearsal cleanup fails after the hash is known | failed: folder_removed | False | refused | False | 0 | False | BLOCKED_INFRA: no rehearsal record |
| PASS | 0.179.0 | G2b record with an empty hash | - | - | refused | False | 0 | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.179.0 | G2c record without a hash | - | - | refused | False | 0 | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.179.0 | G2d record with an invalid hash | - | - | refused | False | 0 | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.179.0 | G2e control: good cleanup, matching hash | good | True | valid | True | 2 | True | - |
| PASS | 0.179.0 | G2f gate without an expected hash | - | - | - | False | 0 | False | no expected hash |
