# Data Quality Report

## 1. Row-Count Reconciliation
| Metric | Count |
| :--- | :--- |
| Raw Generations | 3030 |
| (-) Quarantined (Bad JSON) | 85 |
| (-) Quarantined (Null User) | 23 |
| (-) Deduplicated Rows | 29 |
| **Actual Staged Generations** | **2893** |

**Status:** 
PASS

## 2. Mart Quality Checks
| Check | Result | Status |
| :--- | :--- | :--- |
| Null Primary Keys | 0 | PASS |
| Negative Amounts | 0 | PASS |
| Referential Integrity | 0 | PASS |

## 3. Handling of Required Scenarios
1. **Malformed JSON:** Quarantined to `checks/quarantine/bad_json.csv`
2. **Null user_id:** Quarantined to `checks/quarantine/null_users.csv`
3. **Duplicate id:** Handled via `ROW_NUMBER()` keeping the latest timestamp.
4. **Negative amount:** Quarantined to `checks/quarantine/negative_amounts.csv`
5. **No timezone:** Standardized to UTC using `TIMESTAMPTZ`.
