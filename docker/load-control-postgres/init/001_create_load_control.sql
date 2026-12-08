CREATE TABLE objects (
    id_object BIGSERIAL PRIMARY KEY,
    nm_object_schema VARCHAR(128) NOT NULL,
    nm_object VARCHAR(128) NOT NULL,
    fl_object_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    dt_object_updated TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_objects_schema_table UNIQUE (nm_object_schema, nm_object)
);

CREATE TABLE instances (
    id_instance BIGSERIAL PRIMARY KEY,
    id_object BIGINT NOT NULL REFERENCES objects (id_object),
    nm_stage VARCHAR(20) NOT NULL,
    id_instance_type INTEGER NOT NULL,
    nm_instance_type VARCHAR(100) NOT NULL,
    nm_source_format VARCHAR(20) NOT NULL DEFAULT 'json',
    ds_source_path TEXT NOT NULL,
    ds_checkpoint_location TEXT NOT NULL,
    ds_schema_location TEXT NOT NULL,
    ds_target_path TEXT,
    ds_key_columns TEXT,
    ds_transform_rule VARCHAR(100) NOT NULL DEFAULT 'identity',
    fl_instance_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    dt_instance_updated TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT ck_instances_layer CHECK (nm_stage IN ('raw', 'silver', 'gold')),
    CONSTRAINT ck_instances_tipo CHECK (id_instance_type > 0),
    CONSTRAINT uq_instances_table_layer_type UNIQUE (id_object, nm_stage, id_instance_type)
);

CREATE INDEX ix_objects_enabled ON objects (fl_object_enabled);
CREATE INDEX ix_instances_object_enabled ON instances (id_object, fl_instance_enabled);
