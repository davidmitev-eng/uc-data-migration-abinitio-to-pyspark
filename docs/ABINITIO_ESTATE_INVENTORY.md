# Ab Initio Estate Inventory & Pipeline Map

Construct-level inventory of the source estate
[`Cognition-Partner-Workshops/ts-python-abinitio-etl`](https://github.com/Cognition-Partner-Workshops/ts-python-abinitio-etl)
(`main`, commit `8cc1cc2`), cross-checked against this repo's
`docs/ABINITIO_TO_PYSPARK_MIGRATION_MAP.md` and `src/common/dml.py`.

## 0. What is actually in the estate (read this first)

The estate contains **no `.mp` graph files** — not on `main`, and not in any
branch's history. `graphs/` holds Python modules that emulate graph runtime
behaviour; the `.mp` graphs themselves are referenced only as paths inside the
`.ksh` wrappers.

| Requested construct | Present | Actual |
|---|---|---|
| `graphs/*.mp` | no | `graphs/{cdc_processor,parallel_loader}.py` + `__init__.py` |
| `dml/*.dml` | yes | 8 files |
| `psets/*.pset` | yes | 3 files under `psets/pset_templates/` |
| `scripts/*.ksh` | yes | 3 files |

Consequences for sections 3 and 5 below: graph-level I/O, port→DML bindings and
transform components are **inferred** from the `.ksh` invocations, the PSET
parameters, the DML layouts, the sample `.dat` extracts and the Python graph
emulators — they are not read off graph source. Each inference is marked.
Eight `.mp` graphs and eight PSETs are referenced by the wrappers; only 3 PSETs
exist in the repo, and `orders_pipeline.pset` is referenced by no wrapper.

## 1. File inventory

### `graphs/` (0 × `.mp`)

| File | Contents | Ab Initio construct emulated |
|---|---|---|
| `graphs/cdc_processor.py` | `CDCProcessor(key_columns, compare_columns)` → `process(source_df, target_df)` returns `{inserts, updates, deletes, stats}`; MD5 row hash over non-key columns joined by `\|\|` | Compare Records by Key (CDC), 3 output ports |
| `graphs/parallel_loader.py` | `PartitionManager.generate_ranges()`; `ParallelLoader.run_graph()` shells out to `air_run -g <graph> -pset <pset> -partition=N -start_record -end_record` via a 4-worker thread pool | `m_partition` / partitioned graph execution |
| `graphs/__init__.py` | empty | — |

### `dml/` (8 × `.dml`)

`account_balance.dml`, `account_status.dml`, `common_address.dml`,
`customer.dml`, `customer_address.dml`, `order_items.dml`,
`packed_account.dml`, `transaction_detail.dml` — layouts in section 2.

### `psets/` (3 × `.pset`)

`pset_templates/customer_cdc.pset`, `pset_templates/orders_pipeline.pset`,
`pset_templates/orders_staging.pset`. Plus `psets/pset_manager.py`, which parses
both `define KEY value` and `KEY=value`, expands `$VARS`, and resolves
`{pset_dir}/{env}/{name}.pset` before falling back to the template. No
`dev/`, `uat/` or `prod/` override directories exist in the repo.

### `scripts/` (3 × `.ksh`)

`run_daily_orders.ksh`, `run_customer_cdc.ksh`, `setenv.ksh` (sourced from
`/opt/abinitio/setenv.ksh`, exporting `AI_PROJECT_DIR=/data/projects/enterprise_etl`,
`AI_LOG_DIR`, `AI_DEFAULT_PARTITIONS=4`, `AI_MAX_ERRORS=100`,
`AI_ERROR_ACTION=ABORT`, `AI_CHECKPOINT_ENABLED=true`, and the
`ORACLE_PROD` → `TERADATA_DW` / `ORACLE_STG` connection names).

## 2. DML record layouts

### `customer.dml` — comma-delimited, 4 fields
| Field | DML type | Delimiter | Null clause |
|---|---|---|---|
| `customer_id` | `decimal` | `,` | — |
| `first_name` | `string` | `,` | — |
| `last_name` | `string` | `,` | — |
| `email` | `string` | `\n` (record terminator) | — |

### `common_address.dml` — reusable type, comma-delimited
`type address_t = record` with `street`, `city`, `state`, `zip`, all `string(",")`.

### `customer_address.dml` — comma-delimited, includes `common_address.dml`
| Field | DML type | Delimiter |
|---|---|---|
| `customer_id` | `decimal` | `,` |
| `name` | `string` | `,` |
| `address` | `address_t` (nested record, 4 × `string`) | inherited `,` |
| `phone` | `string` | `\n` |

### `account_balance.dml` — mixed delimiters, 5 fields
| Field | DML type | Delimiter |
|---|---|---|
| `account_id` | `decimal` | `\|` |
| `account_holder` | `string` | `\|` |
| `balance` | `decimal("8.2")` | `\|` |
| `opened_date` | `date("YYYY-MM-DD")` | `;` |
| `branch` | `string` | `\n` |

### `account_status.dml` — comma-delimited, 3 fields + 2 `void` fillers
| Field | DML type | Delimiter |
|---|---|---|
| `id` | `decimal` | `,` |
| `padding1` | `void` (filler, no target column) | `,` |
| `name` | `string` | `,` |
| `padding2` | `void` (filler) | `,` |
| `status` | `string` | `\n` |

### `order_items.dml` — comma-delimited, variable-length arrays
| Field | DML type | Delimiter |
|---|---|---|
| `order_id` | `decimal` | `,` |
| `item_count` | `decimal` (array length driver) | `,` |
| `item_names` | `string(",")[item_count]` — variable-length array | `,` |
| `item_quantities` | `decimal(",")[item_count]` — variable-length array | `,` |
| `order_status` | `string` | `\n` |

### `packed_account.dml` — fixed-length binary (mainframe), no delimiters
| Field | DML type | Width |
|---|---|---|
| `account_num` | `packed_decimal(5)` | 5 bytes packed |
| `balance` | `packed_decimal("7.2")` | packed, scale 2 |
| `status_code` | `zoned_decimal(4)` | 4 bytes zoned |
| `account_name` | `string(20)` | fixed 20 |

### `transaction_detail.dml` — comma-delimited, nested + conditional + array
| Field | DML type | Delimiter | Null clause |
|---|---|---|---|
| `txn_id` | `decimal` | `,` | — |
| `txn_timestamp` | `datetime("YYYY-MM-DD HH24:MI:SS")` | `,` | — |
| `customer_id` | `decimal` | `,` | — |
| `txn_type` | `decimal` | `,` | — |
| `merchant_info.merchant_name` | `string` (nested record) | `,` | `null("")` |
| `merchant_info.merchant_category` | `string` | `,` | — |
| `merchant_info.amount` | `decimal("10.2")` | `,` | — |
| `item_count` | `decimal` (array length driver) | `,` | — |
| `line_items[item_count].sku` | `string` — `record[item_count]` array | `,` | — |
| `line_items[item_count].quantity` | `decimal` | `,` | — |
| `line_items[item_count].line_total` | `decimal("8.2")` | `,` | — |
| `refund_details.original_txn_id` | `decimal`, **conditional** `if (txn_type == 2)` | `,` | — |
| `refund_details.refund_reason` | `string`, conditional | `,` | — |
| `channel` | `string` | `\n` | `null("UNKNOWN")` |

## 3. Graphs (inferred — no `.mp` source available)

Ports and components below are inferred from the wrapper step names, the PSET
parameters they pass, and the emulator modules.

| Graph (referenced path) | Wrapper / phase | Reads | Writes | DML bound | Transform components (inferred) |
|---|---|---|---|---|---|
| `graphs/orders/extract_orders.mp` | `run_daily_orders.ksh` ph.1 | source extract at `SOURCE_PATH` (`/data/dev/raw/orders`), pipe-delimited | extract landing area | order extract layout (see §6 caveat; `order_items.dml` per `orders_staging.pset` `DML_FILE`) | Input File → Reformat → Output File |
| `graphs/orders/cdc_orders.mp` | ph.2, `-partition 4` | extract + prior orders snapshot | insert/update/delete deltas under `/data/cdc/orders/delta` | same | **Compare Records by Key** (multi-output), Dedup Sorted |
| `graphs/orders/load_staging_orders.mp` | ph.3 | `/data/cdc/orders/delta` | `STAGING.ORDERS` + `REJECT_PATH=/data/rejects/orders` | `order_items.dml` (`DML_FILE`) | Reformat, Filter (reject port), `LOAD_MODE=MERGE` output |
| `graphs/orders/prod_rollover_orders.mp` | ph.4 | `STAGING.ORDERS` | production/reporting table | same | **Rollup** (aggregate by order date) |
| `graphs/customer/snapshot_customer.mp` | `run_customer_cdc.ksh` step 1 | `/data/raw/customer`, comma-delimited | `CURRENT_SNAPSHOT_PATH` | `customer.dml` + `customer_address.dml` (`address_t`) | Input File → Reformat → Output File |
| `graphs/customer/cdc_detect_customer.mp` | step 2, `-partition 8` | `PREVIOUS_SNAPSHOT_PATH` + `CURRENT_SNAPSHOT_PATH` | `CDC_OUTPUT_PATH` (inserts/updates/deletes) | `customer.dml` (+ address) | **Compare Records by Key** on `KEY_COLUMNS=customer_id`, hash over `HASH_COLUMNS`; 3 output ports |
| `graphs/customer/apply_customer_changes.mp` | step 3 | `CDC_OUTPUT_PATH` | `TARGET_TABLE=STAGING.CUSTOMER_MASTER` | `customer.dml` | Filter by delta class → Join/upsert per class |
| `graphs/customer/audit_customer_changes.mp` | step 4 | `CDC_OUTPUT_PATH` | `AUDIT_TABLE=AUDIT.CUSTOMER_CHANGES` (`RETENTION_DAYS=90`) | `customer.dml` | Reformat (add `RUN_TIMESTAMP`) → Output File |

Components explicitly evidenced in the estate rather than inferred: Compare
Records by Key (`graphs/cdc_processor.py`) and partitioned execution
(`graphs/parallel_loader.py`). No Scan, Lookup, Join or Rollup implementation
exists in the repo — those appear only in the README/migration-map component
tables.

## 4. `.ksh` wrappers — phase sequence

### `scripts/run_daily_orders.ksh`
AutoSys job `JOB_DAILY_ORDERS_LOAD`, daily. `set -e`, sources
`/opt/abinitio/setenv.ksh`, logs to `${AI_LOG_DIR}/orders/$(date +%Y%m%d)`,
passes `BATCH_DATE` to every step.

| Phase | Graph | PSET | Extra params |
|---|---|---|---|
| 1 Extract | `extract_orders.mp` | `orders_extract.pset` *(missing)* | `BATCH_DATE` |
| 2 CDC | `cdc_orders.mp` | `orders_cdc.pset` *(missing)* | `BATCH_DATE`, `-partition 4` |
| 3 Staging load | `load_staging_orders.mp` | `orders_staging.pset` | `BATCH_DATE` |
| 4 Production rollover | `prod_rollover_orders.mp` | `orders_prod.pset` *(missing)* | `BATCH_DATE` |

Only phase 1 checks `RC` and aborts; because each `air sandbox run` is piped to
`tee`, the pipeline's status is `tee`'s, so both that guard and `set -e` are blind
to graph failure — the shell always proceeds to the next phase. Aborting on error
can only come from inside the Ab Initio runtime (`AI_ERROR_ACTION=ABORT`), which
does not restore the masked shell status, so a failed graph never stops the
wrapper.

### `scripts/run_customer_cdc.ksh`
AutoSys job `JOB_CUSTOMER_CDC`, every 4 hours. `set -e`, log dir
`${AI_LOG_DIR}/customer/$(date +%Y%m%d_%H%M)`, `RUN_TIMESTAMP` passed to all steps.

| Step | Graph | PSET | Extra params |
|---|---|---|---|
| 1 Snapshot | `snapshot_customer.mp` | `customer_snapshot.pset` *(missing)* | `RUN_TIMESTAMP` |
| 2 CDC detect | `cdc_detect_customer.mp` | `customer_cdc.pset` | `RUN_TIMESTAMP`, `-partition 8` |
| 3 Apply | `apply_customer_changes.mp` | `customer_apply.pset` *(missing)* | `RUN_TIMESTAMP` |
| 4 Audit | `audit_customer_changes.mp` | `customer_audit.pset` *(missing)* | `RUN_TIMESTAMP` |

### `scripts/setenv.ksh`
No graph invocations; exports paths, DB aliases, partition/error/checkpoint
defaults (listed in §1).

## 5. PSET parameters and consuming graphs

### `customer_cdc.pset` → `cdc_detect_customer.mp` (step 2)
| Key | Value |
|---|---|
| `SOURCE_PATH` | `/data/raw/customer` |
| `TARGET_TABLE` | `STAGING.CUSTOMER_MASTER` |
| `PREVIOUS_SNAPSHOT_PATH` | `/data/snapshots/customer/previous` |
| `CURRENT_SNAPSHOT_PATH` | `/data/snapshots/customer/current` |
| `CDC_OUTPUT_PATH` | `/data/cdc/customer` |
| `PARTITION_COUNT` | `8` |
| `HASH_COLUMNS` | `customer_id,name,address,phone,email,status` |
| `KEY_COLUMNS` | `customer_id` |
| `BATCH_SIZE` | `100000` |
| `MAX_ERRORS` | `50` |
| `AUDIT_TABLE` | `AUDIT.CUSTOMER_CHANGES` |
| `RETENTION_DAYS` | `90` |

`TARGET_TABLE` and `AUDIT_TABLE` name the step 3 and step 4 targets, but the
wrapper passes those steps their own PSETs (`customer_apply.pset`,
`customer_audit.pset`), and both are absent from the repo. `pset_manager.py`
falls back only from an environment override to the template of the *same* name,
so nothing makes `customer_cdc.pset` supply steps 3 and 4 — their parameters are
simply missing from the estate.

### `orders_staging.pset` → `load_staging_orders.mp` (ph.3)
| Key | Value |
|---|---|
| `SOURCE_PATH` | `/data/cdc/orders/delta` |
| `TARGET_TABLE` | `STAGING.ORDERS` |
| `TARGET_SCHEMA` | `STAGING` |
| `PARTITION_COUNT` | `4` |
| `LOAD_MODE` | `MERGE` |
| `BATCH_SIZE` | `50000` |
| `MAX_ERRORS` | `100` |
| `REJECT_PATH` | `/data/rejects/orders` |
| `CHECKPOINT_DIR` | `/tmp/abinitio/checkpoints/orders_staging` |
| `DML_FILE` | `/data/projects/enterprise_etl/dml/order_items.dml` |
| `RECORD_SOURCE` | `ORDER_SYSTEM` |
| `SLA_MINUTES` | `30` |

### `orders_pipeline.pset` → no wrapper reference (dev defaults for the orders chain)
| Key | Value |
|---|---|
| `SOURCE_PATH` | `/data/dev/raw/orders` |
| `TARGET_TABLE` | `DEV.STAGING.ORDERS` |
| `PARTITION_COUNT` | `4` |
| `BATCH_SIZE` | `50000` |
| `LOG_LEVEL` | `DEBUG` |
| `RECORD_SOURCE` | `ORDER_SYSTEM_DEV` |
| `MAX_ERRORS` | `100` |
| `CHECKPOINT_DIR` | `/tmp/abinitio/checkpoints/orders` |

## 6. Per-pipeline map and migration classification

`set-based` = expressible as declarative select/filter/join/groupBy (dbt-style
PySpark candidate). `procedural` = multi-output ports, compare-by-key CDC, or
nested-array flattening → custom PySpark job.

| Pipeline unit | Reads | Writes | DML bound | Class | Rationale | PySpark target |
|---|---|---|---|---|---|---|
| Orders extract (ph.1) | `/data/dev/raw/orders` (pipe) | extract landing | order extract layout | set-based | single-port typed projection | `src/jobs/stg_orders.py` (on `main`) |
| Orders CDC (ph.2) | extract + prior snapshot | 3 delta sets | order extract layout | **procedural** | compare-by-key, 3 output ports | not yet converted |
| Orders staging load (ph.3) | `/data/cdc/orders/delta` | `STAGING.ORDERS` + rejects | `order_items.dml` | **procedural** | reject port = 2nd output; `LOAD_MODE=MERGE` | folded into `src/jobs/stg_orders.py` (rejects/MERGE not modelled) |
| Orders prod rollover (ph.4) | `STAGING.ORDERS` | daily reporting table | order extract layout | set-based | `Rollup` → `groupBy().agg()` | `src/jobs/mart_daily_orders.py` (on `main`) |
| Customer snapshot (step 1) | `/data/raw/customer` (comma) | current snapshot | `customer.dml` + `customer_address.dml` | set-based | pass-through reformat | `src/jobs/stg_customers.py` (on `main`) |
| Customer CDC detect (step 2) | previous + current snapshot | inserts/updates/deletes | `customer.dml` | **procedural** | Compare Records by Key on `customer_id`, hash over `HASH_COLUMNS`, 3 ports | `src/jobs/cdc_customers.py` (planned) |
| Customer apply (step 3) | CDC output | `STAGING.CUSTOMER_MASTER` | `customer.dml` | **procedural** | per-delta-class upsert (MERGE semantics) | part of `cdc_customers.py` |
| Customer audit (step 4) | CDC output | `AUDIT.CUSTOMER_CHANGES` | `customer.dml` | set-based | append with run timestamp | not yet converted |
| Transaction detail | transactions extract (`transaction_detail.dml`) | curated transactions | `transaction_detail.dml` | **procedural** | nested `merchant_info`, `record[item_count]` array flatten, conditional `refund_details`, `null(...)` defaults | `src/jobs/curated_transactions.py` (converted in PR #2, not on `main` yet) |
| Account balance / status / packed account | `/data/*` (no extract in repo) | — | `account_balance.dml`, `account_status.dml`, `packed_account.dml` | set-based (balance/status), **procedural** (packed) | packed/zoned decimal needs byte-level decode; `void` fillers must be dropped | **unmapped** — no job, no schema, no raw data |

## 7. Cross-check against the existing migration reference

Agreements with `docs/ABINITIO_TO_PYSPARK_MIGRATION_MAP.md`: the five program-level
rows match this inventory's classification (customer snapshot / orders extract-staging /
orders rollover as set-based and already on `main`; transactions flatten and
customer CDC as the procedural, still-to-convert pair), and the DML type,
delimiter and `null(...)` rules match the layouts in section 2.

Divergences and gaps found:

1. **`.mp` graphs do not exist.** The map's "Graph (`.mp`) → a job module under
   `src/jobs/`" row has no source-side artefact to point at; graph semantics are
   only recoverable from the wrappers, PSETs and the two Python emulators.
2. **Order layout mismatch.** `orders_staging.pset` binds
   `DML_FILE=dml/order_items.dml` (`decimal order_id`, variable-length
   `item_names[]` / `item_quantities[]`), but the only orders extracts available
   (`data/sample/orders.dat` in the estate, `data/raw/orders.dat` in this repo)
   are a flat 7-field
   pipe-delimited layout (`ORD-2024-0001|1049|2024-01-21|CANCELLED|4|99.96|USD`),
   and `ORDER_SCHEMA` in `src/common/dml.py` models that flat layout with
   `order_id: StringType`. No DML file in the estate describes the actual orders
   extract, and `order_items.dml`'s arrays are therefore untested by any control.
3. **`transaction_detail.dml` is only partly represented.** `TRANSACTION_SCHEMA`
   flattens one line item into the header (12 columns) — it carries no
   `ArrayType`, so multi-item transactions cannot round-trip, and the conditional
   `refund_details` block (`original_txn_id`, `refund_reason`) is absent from both
   the schema and the extract, so `txn_type == 2` rows are indistinguishable from
   type 1 apart from `txn_type`. The `null("")` default on `merchant_name` has no
   parity control (only `channel`/`null("UNKNOWN")` does, via
   `check_transactions_channel_parity`).
4. **Decimal precision is widened.** DML declares `decimal("10.2")` for
   `merchant_info.amount` and `decimal("8.2")` for `line_total` and
   `account_balance.balance`; `src/common/dml.py` uses `DecimalType(12, 2)` for all
   of them. Harmless for the current data, but it is not a faithful layout mapping.
5. **Five DML files have no PySpark counterpart:** `account_balance.dml`,
   `account_status.dml`, `packed_account.dml` (packed/zoned decimal — the map lists
   a rule but no target), and `common_address.dml`/`customer_address.dml`, which are
   folded into `CUSTOMER_SCHEMA` as flat `street`/`city`/`state`/`zip` rather than a
   nested struct. `void` filler fields (`account_status.dml`) have no mapping rule
   in the map at all.
6. **Missing PSETs.** Six of the eight PSETs the wrappers invoke are absent
   (`orders_extract`, `orders_cdc`, `orders_prod`, `customer_snapshot`,
   `customer_apply`, `customer_audit`); `orders_pipeline.pset` exists but is
   invoked by nothing. Parameters for the orders extract and rollover phases
   (source path, target, partitioning) can only be taken from
   `orders_pipeline.pset` by assumption.
7. **`utils/dml_parser.py` cannot parse any DML file in the estate.** It expects
   `record <name> {` and `type(size) field;`, whereas every file uses
   `record` + `type("<delim>") field;`. Its `TYPE_MAP` also lacks `packed_decimal`,
   `zoned_decimal` and `void`. It is not a usable source of truth for schema
   extraction — the hand-transcribed schemas in `src/common/dml.py` are.
