# NexusAI reporting definitions

## Batch failure rate

The edition 1 batch failure rate is 3.29%. Power BI divides 362 failed observations by 11,000 batch observations. The 397 failure category occurrences can overlap. See powerbi/README.md, Model contract and Verification levels.

## Operational failure rate

The operational reference failure rate is 3.39% (339 failures in 10,000 observations). See docs/verification/wp7-final.md, Regression and access.

## Message outcomes

The edition 1 simulation processed 43 messages. It accepted 33, counted three duplicates and rejected seven (one conflict and six invalid messages). See README.md, WP6 verified results, and powerbi/README.md.

## Mechanical power

Mechanical power in kW is calculated as torque in N·m × 2π × rpm / 60,000. It measures instantaneous shaft power. See docs/verification/wp7-5-intermediate.md, Metric dictionary.
