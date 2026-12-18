BEGIN;

INSERT INTO metadata.data_sources (
    source_name,
    source_type,
    source_uri,
    description,
    is_active
)
VALUES (
    'uci_ai4i_2020',
    'CSV',
    'https://archive.ics.uci.edu/dataset/601/ai4i+2020+predictive+maintenance+dataset',
    'Synthetic industrial predictive maintenance dataset containing equipment observations and failure indicators.',
    TRUE
)
ON CONFLICT (source_name)
DO NOTHING;

COMMIT;