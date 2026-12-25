# NexusAI • local Power BI project

Open [NexusAI.pbip](NexusAI.pbip) in Power BI Desktop or open the linked
[report definition](NexusAI.Report/definition.pbir). The project contains
the report and semantic model source, not a populated Desktop cache.
All data is synthetic. No Power BI Service upload or scheduled refresh is required.

## Local connection

Use database authentication for 127.0.0.1:5432, database nexusai, account
nexusai_bi_reader. Obtain its password privately from the local provisioning
owner (WP7_BI_PASSWORD). Never give the report the admin, publisher, exporter
or transformation account. Review each native query before approving it.
The queries read only bi.published_gold. Keep Desktop cache files out of Git.

Every query requests edition 1. This keeps seven separate imports on the
same verified release even when another edition is published mid-refresh.
Before repinning, verify the release in PostgreSQL, change EDITION in
build_report.py and update all seven Desktop queries and page labels together.
Run verify_report.py with the dedicated analytics environment. The generator
only creates a fresh project in a separate directory without a Desktop model.
Do not overwrite the saved report. The optional --schemas check needs
Microsoft to serve the exact versions referenced by the saved files.
Report navigation uses the five page tabs.

| Page | Interpretation |
|---|---|
| Executive overview | One complete synthetic Delta batch. Product and category charts use their own grains. |
| Product performance | Compare L/M/H volume, failures, class rates and average mechanical power. |
| Failure patterns | Codes overlap. The denominator is all batch observations for each individual category. |
| Quality and lineage | Simulated message outcomes, publishing version and run IDs. Duplicates are separate from rejections. |
| Equipment simulation | Accepted simulated readings by equipment. These are stored summaries, not a live feed. |

## Model contract

The [Desktop TMDL model](NexusAI.SemanticModel/definition/model.tmdl) imports one Release record
and six Gold summaries. Each fact filters from Release.EditionId through a
single-direction many-to-one relationship. No summary joins to another.
Product selections affect product measures only. Batch cards describe the
whole publication. No original event chronology or tool-wear drill-through
is available from these six aggregates.

DAX observations and failures sum stored N and F, and rates use DIVIDE
of those sums. Power uses SELECTEDVALUE of published means and should be
read at the source group grain. No unweighted mean of means is used. Peak
power is MAX. Category rate uses one code's occurrences / published N and
returns blank without a single code. Message shares divide matching counts
by total. Undefined rates remain blank. The 397 category occurrences in
edition 1 are independent of the 362 failed observations.

## Verification levels

verify_report.py checks PBIR bindings and runs the native SQL from the actual
model file with the BI account in one read-only transaction. --schemas also
downloads public Microsoft schemas and checks JSON structure. Neither step
executes DAX. Check Desktop data refresh, cards, cross-filtering and blank
selection behaviour before signing off a deployment. Expected edition 1
totals are 11,000 batch observations, 362 failures, 3.29%, 43 messages,
33 accepted and seven rejected. See the [verification record](../docs/verification/wp7-final.md).

### Desktop acceptance checklist

1. If Load stays at Evaluating, check for a hidden modal. Resolve the
   prompt locally or reopen the project after preserving any edits.
   Confirm the local endpoint and database login. Do not paste passwords
   into a query or a support message.
2. Refresh all seven tables. Check the two run IDs on the lineage page
   against the verification record and confirm edition 1 throughout.
3. Check all 35 data visuals for rendering errors. Compare the overview
   with SQL. Select a product class and check its own rate and volume.
   The separate batch summary should retain the full population.
4. Confirm the five codes total 397 occurrences. Clear code selection and
   check that the combined category rate is blank. Check rejection at
   16.28% and simulation failure at 0.00%. Inspect each machine's peak.
5. Record the Desktop version, refresh outcome, observed cards and any
   mismatches. Keep local cache and source credentials out of Git.

Microsoft references: [report format](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-report),
[semantic model format](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-dataset)
and [PostgreSQL connector](https://learn.microsoft.com/en-us/power-query/connectors/postgresql).
