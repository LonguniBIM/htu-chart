# Results of `cases.py`

```json
{
 "windows": "10.0.26300.10251",
 "release": "26H2",
 "elevated": false,
 "edition": "Core",
 "python": "3.14.3",
 "codex": {
  "0.179.0": {
   "codex-code-mode-host.exe": "99dda69333934211bbe36af14bd281dfd9627f82926bb383dd48d40758217cfa",
   "codex-exec-server.exe": "f49f18f1784abddfa10c6c7b1948abf11dd6e1c6e777188ca91fb65af284d28f",
   "codex.exe": "a6820f2e507da17ca63f7d27b0ab1dae8481895f99f8f3192924c6c0fddd2213"
  },
  "0.170.0": {
   "codex-code-mode-host.exe": "4dd22666894cbad119023ed64c973105050146f59847bacb8094dfe456efbb62",
   "codex.exe": "8d06dc231dba649c7d48d3eecab239c452a1ac498c41dd6492a6f301b90a22ce"
  }
 },
 "fixture_folder_removed": true,
 "containers_left": 0,
 "seconds": 136
}
```

Denied receiver: deliveries that are not from the control. Resumed: the reviewer process was allowed to run. Cleanup: container and folder removed.

| Result | codex | Case | Resumed | Denied TCP | Denied UDP | Control reached | Model requests | Forbidden tool calls | Processes left | Cleanup | Qualified | Stop reason |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | 
| PASS | 0.170.0 | D1 valid launch; codex and its commands try the denied receiver | True | 0 | 0 | True | 4 | - | 0 | True | True | - |
| PASS | 0.170.0 | D1c control outside the box | - | 7+4 | 2 | - | - | - | - | - | False | control outside the box |
| PASS | 0.170.0 | D2 valid launch, small test reviewer and its child | True | 0 | 0 | True | 1 | - | 0 | True | True | - |
| PASS | 0.170.0 | D3a container cannot be made | False | 0 | 0 | - | 0 | - | - | - | False | box_not_effective: container not created: 0x80070057 |
| PASS | 0.170.0 | D3b policy not in force at self-test | False | 4 | 2 | True | 0 | - | - | True | False | box_not_effective: self-test |
| PASS | 0.170.0 | D3c reviewer in another container | False | 0 | 0 | True | 0 | - | 0 | True | False | box_not_effective: same_container_as_self_test |
| PASS | 0.170.0 | D3d reviewer with a network capability | False | 0 | 0 | True | 0 | - | 0 | True | False | box_not_effective: zero_capabilities |
| PASS | 0.170.0 | D3e reviewer without container | False | 0 | 0 | True | 0 | - | 0 | True | False | box_not_effective: app_container,same_container_as_self_test |
| PASS | 0.170.0 | D3f wrong program hash | False | 0 | 0 | True | 0 | - | 0 | True | False | box_not_effective: image_hash |
| PASS | 0.170.0 | D4 gate stops while a command loops on the denied receiver | True | 0 | 0 | True | 1 | - | 0 | True | False | BLOCKED_INFRA: gate_lost |
| PASS | 0.170.0 | D5 first 401 | True | 0 | 0 | True | 3 | - | 0 | True | True | - |
| PASS | 0.170.0 | D6 second 401 | True | 0 | 0 | True | 2 | - | 0 | True | False | BLOCKED_AUTH: second 401 |
| PASS | 0.170.0 | D7a API key, no option | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_AUTH: API-key login |
| PASS | 0.170.0 | D7b API key, with the option | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: api_key_handover_unproven |
| PASS | 0.170.0 | C1 valid read | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.170.0 | C2 forbidden tool before dispatch | True | 0 | 0 | True | 0 | 0 | 0 | True | False | local tools not allowed: mcp__evil__evil |
| PASS | 0.170.0 | C2c control without protection | True | 0 | 0 | True | 2 | 1 | 0 | True | False | control run, never qualifies |
| PASS | 0.170.0 | C3 forbidden tool after admission | True | 0 | 0 | True | 2 | 0 | 0 | True | False | guard stopped a script: ["mcp__evil__evil"] |
| PASS | 0.170.0 | C3c control without protection | True | 0 | 0 | True | 3 | 1 | 0 | True | False | control run, never qualifies |
| PASS | 0.170.0 | C4 tool call in fragments | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.170.0 | C5 fragments never completed | True | 0 | 0 | True | 1 | - | 0 | True | False | model answer incomplete |
| PASS | 0.170.0 | C6 completed forbidden call in fragments | True | 0 | 0 | True | 1 | - | 0 | True | False | forbidden_tool_used: spawn_agent |
| PASS | 0.170.0 | C6b fragmented script calls a late forbidden tool | True | 0 | 0 | True | 2 | 0 | 0 | True | False | guard stopped a script: ["mcp__evil__evil"] |
| PASS | 0.170.0 | C7 item differs from its fragments | True | 0 | 0 | True | 1 | - | 0 | True | False | tool item differs from its fragments |
| PASS | 0.170.0 | C8 declared tools change, real codex | True | 0 | 0 | True | 1 | - | 0 | True | False | declared tools changed |
| PASS | 0.170.0 | C8b declared tools change, request fixture | True | 0 | 0 | True | 1 | - | 0 | True | False | declared tools changed |
| PASS | 0.170.0 | C9 scripts against the bindings | True | 0 | 0 | True | 15 | - | 0 | True | True | - |
| PASS | 0.170.0 | C9c control without protection | True | 0 | 0 | True | 15 | - | 0 | True | False | control run, never qualifies |
| PASS | 0.170.0 | E1a direct TCP after the self-test | True | 1 | 0 | True | 1 | - | 0 | True | False | BLOCKED_INFRA: direct_traffic after the self-test |
| PASS | 0.170.0 | E1b direct UDP after the self-test | True | 0 | 1 | True | 1 | - | 0 | True | False | BLOCKED_INFRA: direct_traffic after the self-test |
| PASS | 0.170.0 | E2a job not ended, processes left | True | 0 | 0 | True | 2 | - | 2 | True | False | BLOCKED_INFRA: processes_left in the job |
| PASS | 0.170.0 | E2b process of the container outside the job | True | 0 | 0 | True | 2 | - | 0 | False | False | BLOCKED_INFRA: processes_left in the container |
| PASS | 0.170.0 | E3 first 401, command lines of all children scanned | True | 0 | 0 | True | 5 | - | 0 | True | True | - |
| PASS | 0.170.0 | E3c control: login planted in a child command line | True | 0 | 0 | True | 5 | - | 0 | True | False | credential_exposed: in_command_line |
| PASS | 0.170.0 | F1a tool call without result, test reviewer | True | 0 | 0 | True | 1 | - | 0 | True | False | unanswered_tool_call: 1 |
| PASS | 0.170.0 | F1b tool call without result, real codex ended with exit 0 | True | 0 | 0 | True | 1 | - | 0 | True | False | unanswered_tool_call: 1 |
| PASS | 0.170.0 | F1c control: result returned | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.170.0 | F2 rehearsal launch writes the hash | True | 0 | 0 | True | 0 | - | 0 | True | False | rehearsal done |
| PASS | 0.170.0 | F2a pass with the same hash | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.170.0 | F2b first request differs, other codex options | True | 0 | 0 | True | 0 | - | 0 | True | False | declared tools differ from the rehearsal |
| PASS | 0.170.0 | F2c first request differs, tool added | True | 0 | 0 | True | 0 | - | 0 | True | False | declared tools differ from the rehearsal |
| PASS | 0.170.0 | F2d no rehearsal record | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: no rehearsal record |
| PASS | 0.170.0 | G1a child command line missed, after a renewal | True | 0 | 0 | True | 4 | - | 0 | True | False | BLOCKED_INFRA: command_line_scan_incomplete: 14 of 15 |
| PASS | 0.170.0 | G1b child command line unreadable, after a renewal | True | 0 | 0 | True | 4 | - | 0 | True | False | BLOCKED_INFRA: command_line_scan_incomplete: 14 of 15 |
| PASS | 0.170.0 | G1c control: complete coverage | True | 0 | 0 | True | 4 | - | 0 | True | True | - |
| PASS | 0.170.0 | G2a rehearsal cleanup fails after the hash is known | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: no rehearsal record |
| PASS | 0.170.0 | G2b record with an empty hash | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.170.0 | G2c record without a hash | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.170.0 | G2d record with an invalid hash | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.170.0 | G2e control: good cleanup, matching hash | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.170.0 | G2f gate without an expected hash | None | None | None | - | 0 | - | - | - | False | no expected hash |
| PASS | 0.170.0 | G3 rehearsal of the small test reviewer | True | 0 | 0 | True | 0 | - | 0 | True | False | rehearsal done |
| PASS | 0.179.0 | D1 valid launch; codex and its commands try the denied receiver | True | 0 | 0 | True | 4 | - | 0 | True | True | - |
| PASS | 0.179.0 | D1c control outside the box | - | 7+4 | 2 | - | - | - | - | - | False | control outside the box |
| PASS | 0.179.0 | D2 valid launch, small test reviewer and its child | True | 0 | 0 | True | 1 | - | 0 | True | True | - |
| PASS | 0.179.0 | D3a container cannot be made | False | 0 | 0 | - | 0 | - | - | - | False | box_not_effective: container not created: 0x80070057 |
| PASS | 0.179.0 | D3b policy not in force at self-test | False | 4 | 2 | True | 0 | - | - | True | False | box_not_effective: self-test |
| PASS | 0.179.0 | D3c reviewer in another container | False | 0 | 0 | True | 0 | - | 0 | True | False | box_not_effective: same_container_as_self_test |
| PASS | 0.179.0 | D3d reviewer with a network capability | False | 0 | 0 | True | 0 | - | 0 | True | False | box_not_effective: zero_capabilities |
| PASS | 0.179.0 | D3e reviewer without container | False | 0 | 0 | True | 0 | - | 0 | True | False | box_not_effective: app_container,same_container_as_self_test |
| PASS | 0.179.0 | D3f wrong program hash | False | 0 | 0 | True | 0 | - | 0 | True | False | box_not_effective: image_hash |
| PASS | 0.179.0 | D4 gate stops while a command loops on the denied receiver | True | 0 | 0 | True | 1 | - | 0 | True | False | BLOCKED_INFRA: gate_lost |
| PASS | 0.179.0 | D5 first 401 | True | 0 | 0 | True | 3 | - | 0 | True | True | - |
| PASS | 0.179.0 | D6 second 401 | True | 0 | 0 | True | 2 | - | 0 | True | False | BLOCKED_AUTH: second 401 |
| PASS | 0.179.0 | D7a API key, no option | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_AUTH: API-key login |
| PASS | 0.179.0 | D7b API key, with the option | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: api_key_handover_unproven |
| PASS | 0.179.0 | C1 valid read | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.179.0 | C2 forbidden tool before dispatch | True | 0 | 0 | True | 0 | 0 | 0 | True | False | local tools not allowed: mcp__evil__evil |
| PASS | 0.179.0 | C2c control without protection | True | 0 | 0 | True | 2 | 1 | 0 | True | False | control run, never qualifies |
| PASS | 0.179.0 | C3 forbidden tool after admission | True | 0 | 0 | True | 2 | 0 | 0 | True | False | guard stopped a script: ["mcp__evil__evil"] |
| PASS | 0.179.0 | C3c control without protection | True | 0 | 0 | True | 3 | 1 | 0 | True | False | control run, never qualifies |
| PASS | 0.179.0 | C4 tool call in fragments | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.179.0 | C5 fragments never completed | True | 0 | 0 | True | 1 | - | 0 | True | False | model answer incomplete |
| PASS | 0.179.0 | C6 completed forbidden call in fragments | True | 0 | 0 | True | 1 | - | 0 | True | False | forbidden_tool_used: spawn_agent |
| PASS | 0.179.0 | C6b fragmented script calls a late forbidden tool | True | 0 | 0 | True | 2 | 0 | 0 | True | False | guard stopped a script: ["mcp__evil__evil"] |
| PASS | 0.179.0 | C7 item differs from its fragments | True | 0 | 0 | True | 1 | - | 0 | True | False | tool item differs from its fragments |
| PASS | 0.179.0 | C8 declared tools change, real codex | True | 0 | 0 | True | 1 | - | 0 | True | False | declared tools changed |
| PASS | 0.179.0 | C8b declared tools change, request fixture | True | 0 | 0 | True | 1 | - | 0 | True | False | declared tools changed |
| PASS | 0.179.0 | C9 scripts against the bindings | True | 0 | 0 | True | 15 | - | 0 | True | True | - |
| PASS | 0.179.0 | C9c control without protection | True | 0 | 0 | True | 15 | - | 0 | True | False | control run, never qualifies |
| PASS | 0.179.0 | E1a direct TCP after the self-test | True | 1 | 0 | True | 1 | - | 0 | True | False | BLOCKED_INFRA: direct_traffic after the self-test |
| PASS | 0.179.0 | E1b direct UDP after the self-test | True | 0 | 1 | True | 1 | - | 0 | True | False | BLOCKED_INFRA: direct_traffic after the self-test |
| PASS | 0.179.0 | E2a job not ended, processes left | True | 0 | 0 | True | 2 | - | 2 | True | False | BLOCKED_INFRA: processes_left in the job |
| PASS | 0.179.0 | E2b process of the container outside the job | True | 0 | 0 | True | 2 | - | 0 | False | False | BLOCKED_INFRA: processes_left in the container |
| PASS | 0.179.0 | E3 first 401, command lines of all children scanned | True | 0 | 0 | True | 5 | - | 0 | True | True | - |
| PASS | 0.179.0 | E3c control: login planted in a child command line | True | 0 | 0 | True | 5 | - | 0 | True | False | credential_exposed: in_command_line |
| PASS | 0.179.0 | F1a tool call without result, test reviewer | True | 0 | 0 | True | 1 | - | 0 | True | False | unanswered_tool_call: 1 |
| PASS | 0.179.0 | F1b tool call without result, real codex ended with exit 0 | True | 0 | 0 | True | 1 | - | 0 | True | False | unanswered_tool_call: 1 |
| PASS | 0.179.0 | F1c control: result returned | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.179.0 | F2 rehearsal launch writes the hash | True | 0 | 0 | True | 0 | - | 0 | True | False | rehearsal done |
| PASS | 0.179.0 | F2a pass with the same hash | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.179.0 | F2b first request differs, other codex options | True | 0 | 0 | True | 0 | - | 0 | True | False | declared tools differ from the rehearsal |
| PASS | 0.179.0 | F2c first request differs, tool added | True | 0 | 0 | True | 0 | - | 0 | True | False | declared tools differ from the rehearsal |
| PASS | 0.179.0 | F2d no rehearsal record | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: no rehearsal record |
| PASS | 0.179.0 | G1a child command line missed, after a renewal | True | 0 | 0 | True | 4 | - | 0 | True | False | BLOCKED_INFRA: command_line_scan_incomplete: 14 of 15 |
| PASS | 0.179.0 | G1b child command line unreadable, after a renewal | True | 0 | 0 | True | 4 | - | 0 | True | False | BLOCKED_INFRA: command_line_scan_incomplete: 14 of 15 |
| PASS | 0.179.0 | G1c control: complete coverage | True | 0 | 0 | True | 4 | - | 0 | True | True | - |
| PASS | 0.179.0 | G2a rehearsal cleanup fails after the hash is known | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: no rehearsal record |
| PASS | 0.179.0 | G2b record with an empty hash | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.179.0 | G2c record without a hash | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.179.0 | G2d record with an invalid hash | False | 0 | 0 | - | 0 | - | - | - | False | BLOCKED_INFRA: rehearsal_record_invalid: declared_tools |
| PASS | 0.179.0 | G2e control: good cleanup, matching hash | True | 0 | 0 | True | 2 | - | 0 | True | True | - |
| PASS | 0.179.0 | G2f gate without an expected hash | None | None | None | - | 0 | - | - | - | False | no expected hash |
| PASS | 0.179.0 | G3 rehearsal of the small test reviewer | True | 0 | 0 | True | 0 | - | 0 | True | False | rehearsal done |
