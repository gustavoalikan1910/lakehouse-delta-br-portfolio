"""CRUD do cadastro operacional usado pelas cargas locais Spark."""

from collections.abc import Callable
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Response, status
from psycopg import Connection, errors

from .database import get_connection
from .schemas import InstanceCreate, InstanceRead, InstanceUpdate, ObjectCreate, ObjectRead, ObjectUpdate

ConnectionDependency = Annotated[Connection, Depends(get_connection)]

app = FastAPI(
    title="Controle de Cargas",
    version="0.1.0",
    description="CRUD dos parametros de carga. DELETE desativa o registro para preservar rastreabilidade.",
)


def _not_found(entity: str, identifier: int) -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"{entity} {identifier} nao encontrado.")


def _handle_integrity_error(operation: Callable[[], Any]) -> Any:
    try:
        return operation()
    except errors.UniqueViolation as error:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Ja existe um registro com esta combinacao de campos.") from error
    except errors.ForeignKeyViolation as error:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="O objeto informado nao existe.") from error


@app.get("/health", tags=["operacao"])
def health(connection: ConnectionDependency) -> dict[str, str]:
    with connection.cursor() as cursor:
        cursor.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/api/objects", response_model=list[ObjectRead], tags=["objetos"])
def list_objects(connection: ConnectionDependency, active_only: bool = False) -> list[dict[str, Any]]:
    query = "SELECT * FROM objects"
    if active_only:
        query += " WHERE fl_object_enabled = TRUE"
    query += " ORDER BY nm_object_schema, nm_object"
    with connection.cursor() as cursor:
        cursor.execute(query)
        return cursor.fetchall()


@app.post("/api/objects", response_model=ObjectRead, status_code=status.HTTP_201_CREATED, tags=["objetos"])
def create_object(payload: ObjectCreate, connection: ConnectionDependency) -> dict[str, Any]:
    def insert() -> dict[str, Any]:
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO objects (nm_object_schema, nm_object, fl_object_enabled) VALUES (%s, %s, %s) RETURNING *", (payload.nm_object_schema, payload.nm_object, payload.fl_object_enabled))
            row = cursor.fetchone()
        connection.commit()
        return row
    return _handle_integrity_error(insert)


@app.patch("/api/objects/{object_id}", response_model=ObjectRead, tags=["objetos"])
def update_object(object_id: int, payload: ObjectUpdate, connection: ConnectionDependency) -> dict[str, Any]:
    values = payload.model_dump(exclude_unset=True)
    if not values:
        raise HTTPException(status_code=422, detail="Informe ao menos um campo para alterar.")
    assignments = ", ".join(f"{field} = %s" for field in values)
    def update() -> dict[str, Any]:
        with connection.cursor() as cursor:
            cursor.execute(f"UPDATE objects SET {assignments}, dt_object_updated = CURRENT_TIMESTAMP WHERE id_object = %s RETURNING *", (*values.values(), object_id))
            row = cursor.fetchone()
        connection.commit()
        if row is None:
            raise _not_found("Objeto", object_id)
        return row
    return _handle_integrity_error(update)


@app.delete("/api/objects/{object_id}", status_code=status.HTTP_204_NO_CONTENT, tags=["objetos"])
def deactivate_object(object_id: int, connection: ConnectionDependency) -> Response:
    with connection.cursor() as cursor:
        cursor.execute("UPDATE objects SET fl_object_enabled = FALSE, dt_object_updated = CURRENT_TIMESTAMP WHERE id_object = %s", (object_id,))
        updated = cursor.rowcount
    connection.commit()
    if not updated:
        raise _not_found("Objeto", object_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@app.get("/api/objects/{object_id}/instances", response_model=list[InstanceRead], tags=["instancias"])
def list_instances(object_id: int, connection: ConnectionDependency, active_only: bool = False) -> list[dict[str, Any]]:
    query = "SELECT * FROM instances WHERE id_object = %s"
    if active_only:
        query += " AND fl_instance_enabled = TRUE"
    query += " ORDER BY nm_stage, id_instance_type"
    with connection.cursor() as cursor:
        cursor.execute(query, (object_id,))
        return cursor.fetchall()


@app.post("/api/instances", response_model=InstanceRead, status_code=status.HTTP_201_CREATED, tags=["instancias"])
def create_instance(payload: InstanceCreate, connection: ConnectionDependency) -> dict[str, Any]:
    fields = tuple(payload.model_dump().keys())
    values = payload.model_dump()
    columns = ", ".join(fields)
    placeholders = ", ".join("%s" for _ in fields)
    def insert() -> dict[str, Any]:
        with connection.cursor() as cursor:
            cursor.execute(f"INSERT INTO instances ({columns}) VALUES ({placeholders}) RETURNING *", tuple(values[field] for field in fields))
            row = cursor.fetchone()
        connection.commit()
        return row
    return _handle_integrity_error(insert)


@app.patch("/api/instances/{instance_id}", response_model=InstanceRead, tags=["instancias"])
def update_instance(instance_id: int, payload: InstanceUpdate, connection: ConnectionDependency) -> dict[str, Any]:
    values = payload.model_dump(exclude_unset=True)
    if not values:
        raise HTTPException(status_code=422, detail="Informe ao menos um campo para alterar.")
    assignments = ", ".join(f"{field} = %s" for field in values)
    def update() -> dict[str, Any]:
        with connection.cursor() as cursor:
            cursor.execute(f"UPDATE instances SET {assignments}, dt_instance_updated = CURRENT_TIMESTAMP WHERE id_instance = %s RETURNING *", (*values.values(), instance_id))
            row = cursor.fetchone()
        connection.commit()
        if row is None:
            raise _not_found("Instancia", instance_id)
        return row
    return _handle_integrity_error(update)


@app.delete("/api/instances/{instance_id}", status_code=status.HTTP_204_NO_CONTENT, tags=["instancias"])
def deactivate_instance(instance_id: int, connection: ConnectionDependency) -> Response:
    with connection.cursor() as cursor:
        cursor.execute("UPDATE instances SET fl_instance_enabled = FALSE, dt_instance_updated = CURRENT_TIMESTAMP WHERE id_instance = %s", (instance_id,))
        updated = cursor.rowcount
    connection.commit()
    if not updated:
        raise _not_found("Instancia", instance_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
