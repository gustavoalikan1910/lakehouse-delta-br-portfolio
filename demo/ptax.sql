-- Cadastro da PTAX no Controle de Cargas para um banco de demonstração.
BEGIN;

INSERT INTO objects (nm_object_schema, nm_object)
VALUES ('bcb', 'ptax')
ON CONFLICT (nm_object_schema, nm_object) DO NOTHING;

INSERT INTO instances (
    id_object, nm_stage, id_instance_type, nm_instance_type, nm_source_format,
    ds_source_path, ds_checkpoint_location, ds_schema_location, ds_target_path, ds_key_columns
)
SELECT id_object, 'raw', 1, 'landing_to_raw', 'json_exploded',
    'landing/bcb_ptax', 'checkpoints/bcb/ptax/landing_to_raw',
    'schemas/bcb/ptax/raw', 'delta/raw/bcb/ptax', NULL
FROM objects WHERE nm_object_schema = 'bcb' AND nm_object = 'ptax'
UNION ALL
SELECT id_object, 'silver', 2, 'raw_to_silver', 'delta',
    'delta/raw/bcb/ptax', 'checkpoints/bcb/ptax/raw_to_silver',
    'schemas/bcb/ptax/silver', 'delta/silver/bcb/ptax', 'dataHoraCotacao'
FROM objects WHERE nm_object_schema = 'bcb' AND nm_object = 'ptax'
ON CONFLICT (id_object, nm_stage, id_instance_type) DO NOTHING;

COMMIT;
