from contextlib import contextmanager
from dataclasses import dataclass
import functools
import os
from pathlib import Path
from typing import Any, Iterable, Iterator, Self, Sequence
import environs
import glob


from karps.errors import errors
from pydantic import ConfigDict, RootModel, Field as PydanticField, SerializerFunctionWrapHandler, model_serializer
import yaml

from karps.models import BaseModel


@dataclass
class Env:
    host: str
    user: str
    password: str
    database: str
    base_path: str = ""
    logging_dir: str = ""
    sql_query_logging: bool = False
    auth_jwt_pubkey_path: Path | None = None
    sbauth_url: str | None = None
    sbauth_api_key: str | None = None
    api_version: str = "v2"


@functools.cache
def get_env() -> Env:
    env = environs.Env()
    env.read_env()

    kwargs: dict[str, Any] = {
        "host": env.str("DB_HOST"),
        "user": env.str("DB_USER"),
        "password": env.str("DB_PASSWORD"),
        "database": env.str("DB_DATABASE"),
        "api_version": env.str("API_VERSION", "v2"),
    }

    MISSING = object()

    def _set_if_present(kwargs, var_name, parser):
        val = parser(var_name, MISSING)
        if val != MISSING:
            kwargs[var_name.lower()] = val

    _set_if_present(kwargs, "BASE_PATH", env.str)
    _set_if_present(kwargs, "LOGGING_DIR", env.str)
    _set_if_present(kwargs, "SQL_QUERY_LOGGING", env.bool)
    _set_if_present(kwargs, "AUTH_JWT_PUBKEY_PATH", env.path)
    _set_if_present(kwargs, "SBAUTH_URL", env.str)
    _set_if_present(kwargs, "SBAUTH_API_KEY", env.str)

    return Env(**kwargs)


class MultiLang(RootModel[str | dict[str, str]]): ...


class ConfigFieldBase(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = PydanticField(
        ..., description="(Machine) name of the field. This name is used by resources to list the available fields."
    )
    type: str = PydanticField(..., description="Type of the field, can be text, integer or float or table.")
    collection: bool = PydanticField(default=False, description="If `true`, the field is a list of `type`.")
    label: MultiLang | None = PydanticField(
        default=None, description="Label for the field, can be in mulitple languages."
    )
    categories: list[str] | None = PydanticField(
        default=None, description="If set, a list of possible values for this field."
    )
    category_labels: dict[str, MultiLang] | None = PydanticField(
        default=None,
        description="For fields with categories, labels for each value (optional, even if categories is given).",
    )
    protected_metadata: bool = PydanticField(
        default=False, description="The field is only available for users with access"
    )

    def model_post_init(self, _):
        if self.label is None:
            self.label = MultiLang(self.name)

    # replace the model serializer with exclude_if on "fields" when we are using Pydantic v2.12
    @model_serializer(mode="wrap")
    def serialize_model(self, handler: SerializerFunctionWrapHandler):
        data = handler(self)
        if data.get("fields") == {}:
            data.pop("fields", None)
        if data.get("categories") is None:
            data.pop("categories", None)
        if data.get("category_labels") is None:
            data.pop("category_labels", None)

        # only include if true
        data.pop("protected_metadata", None)

        return data


class ConfigFieldV1(ConfigFieldBase):
    model_config = ConfigDict(title="ConfigField")

    fields: dict[str, "ConfigFieldV1"] = PydanticField(
        default_factory=dict, description="If type is table, then there can be sub-fields (that cannot be table)."
    )


class ConfigField(ConfigFieldBase):
    kind: str | None = PydanticField(
        default=None, description="Kind/class of data. Can be anything (but there might not be frontend support)."
    )
    fields: dict[str, "ConfigField"] = PydanticField(
        default_factory=dict, description="If type is table, then there can be sub-fields (that cannot be table)."
    )


class Field(ConfigField):
    resource_id: list[str] = PydanticField(
        default_factory=list, description="The resources that this field is available in."
    )


class EntryWord(BaseModel):
    field: str
    description: MultiLang


class ResourceField(BaseModel):
    name: str = PydanticField(
        ..., description="The name of the field. Corresponds to a key under the top-level `fields`."
    )
    primary: bool = PydanticField(
        ..., description="Fields with `primary: true` are more relevant than fields with `primary: false`."
    )


class ResourceConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    resource_id: str = PydanticField(..., description="The resource ID")
    fields: list[ResourceField] = PydanticField(..., description="The fields available in this resource.")
    label: MultiLang = PydanticField(..., description="Name for this resource, can be in mulitple languages.")
    limited_access: bool = PydanticField(
        default=False, description="The resource is only available for users with access"
    )
    protected_metadata: bool = PydanticField(
        default=False, description="The metadata of the resource is only available for users with access"
    )
    description: MultiLang | None = PydanticField(
        default=None, description="Description of this resource, can be in mulitple languages."
    )
    entry_word: EntryWord = PydanticField(..., description="The default field for this resource.")
    updated: int = PydanticField(
        ...,
        description="The timestamp for when this resource was last updated (data or configuration). UNIX timestmap in milliseconds.",
    )
    size: int = PydanticField(..., description="The number of entries in this resource.")
    link: str = PydanticField(..., description="A link to a relevant page for the resource.")
    tags: list[str] | None = PydanticField(
        default=None,
        description="The tags for this resource, see top-level `tags`, for tag labels and description.",
    )

    @property
    def field_names(self):
        return [resource_field.name for resource_field in self.fields]


class Tag(BaseModel):
    label: MultiLang
    description: MultiLang


class ConfigResponseBase(BaseModel):
    resources: list[ResourceConfig] = PydanticField(..., description="All resources available in this instance.")
    tags: dict[str, Tag] = PydanticField(
        ..., description='All tags available in this instance. Will be used by some of the resources under "resources".'
    )


class ConfigResponseV1(ConfigResponseBase):
    model_config = ConfigDict(title="ConfigResponse")

    fields: dict[str, ConfigFieldV1] = PydanticField(..., description="All fields available in this instance.")

    @classmethod
    def from_v2_class(
        cls, resources: list[ResourceConfig], tags: dict[str, Tag], fields: dict[str, ConfigField]
    ) -> Self:
        """
        Adapt configuration to v1 API
        """
        new_fields = {}
        for key, val in fields.items():
            dumped = val.model_dump()
            if "kind" in dumped:
                del dumped["kind"]
            new_fields[key] = ConfigFieldV1(**dumped)
            if "fields" in dumped:
                raise NotImplementedError("fields are not supported in V1")
        return cls(resources=resources, tags=tags, fields=new_fields)


class ConfigResponse(ConfigResponseBase):
    fields: dict[str, ConfigField] = PydanticField(..., description="All fields available in this instance.")


class MainConfig(BaseModel):
    tags: dict[str, Tag]
    fields: dict[str, Field]


@contextmanager
def open_local(config: Env, path: str):
    fp = None
    try:
        config.base_path
        fp = open(os.path.join(config.base_path or ".", path))
        yield fp
    finally:
        if fp:
            fp.close()


def get_allowed_fields(config: MainConfig, allowed: Sequence[str] = ()) -> dict[str, ConfigField]:
    fields = {}
    for key, val in config.fields.items():
        add = True
        if val.protected_metadata:
            for resource_id in val.resource_id:
                if resource_id in allowed:
                    break
            else:
                add = False
        if add:
            new_val = ConfigField(**val.model_dump(exclude={"resource_id"}))
            fields[key] = new_val
    return fields


def get_resource_configs(
    config: Env, resource_id: str | None = None, restrict=True, allowed: Sequence[str] = ()
) -> Iterator[ResourceConfig]:
    """
    Load and return all resource configurations or a single one if resource_id is given
    Arguments:
    config -- needed for base_path
    resource_id -- a specific resource to access
    restrict -- if True, will not return resources that are not in allowed where protected_metadata is set to true
    allowed -- a list of resources that this user has explicit access to
    """
    if resource_id:
        glob_pattern = f"{resource_id}.yaml"
    else:
        glob_pattern = "*"
    # TODO use same sort as in search
    for resource in sorted(glob.glob(os.path.join(config.base_path, f"config/resources/{glob_pattern}"))):
        with open_local(config, resource) as fp:
            rc = ResourceConfig(**yaml.safe_load(fp))
            if not (restrict and rc.protected_metadata and rc.resource_id not in allowed):
                yield rc


def get_resource_config(env: Env, resource_id: str) -> ResourceConfig:
    try:
        return next(get_resource_configs(env, resource_id, restrict=False))
    except StopIteration:
        raise errors.UserError("One or more of the resources are missing")


def load_config(env: Env) -> MainConfig:
    with open_local(env, "config/config.yaml") as fp:
        main = yaml.safe_load(fp)
    with open_local(env, "config/fields.yaml") as fp:
        fields = yaml.safe_load(fp)
    main["fields"] = {field["name"]: field for field in fields}
    return MainConfig(**main)


def format_hit(
    main_config: MainConfig, resource_config: ResourceConfig, hit: list[str | int | bool | None]
) -> dict[str, object]:
    field_lookup = main_config.fields

    def fmt():
        for resource_field, val in zip(resource_config.fields, hit):
            field = field_lookup[resource_field.name]
            yield field.name, val

    return dict(fmt())


def ensure_fields_exist(resources: list[ResourceConfig], fields: Iterable[str]):
    """
    Used in statistics for compile/column param. Queries are allowed to use fields not available in all resources
    """
    for resource in resources:
        for field in fields:
            if field not in ("resource_id", "entry_word") and field not in resource.field_names:
                raise errors.UserError(f"{field} does not exist in {resource.resource_id}")


def get_bool_fields(main_config: MainConfig, resources: list[ResourceConfig]) -> Iterable[str]:
    fields: set[str] = set()
    for resource in resources:
        for resource_field in resource.fields:
            if main_config.fields[resource_field.name].type == "bool":
                fields.add(resource_field.name)
    return fields


def get_collection_fields(main_config: MainConfig, resources: list[ResourceConfig]) -> Iterable[str]:
    fields: set[str] = set()
    for resource in resources:
        for resource_field in resource.fields:
            if main_config.fields[resource_field.name].collection:
                fields.add(resource_field.name)
    return fields


def get_table_fields(main_config: MainConfig, resources: list[ResourceConfig]) -> dict[str, list[str]]:
    fields: dict[str, list[str]] = {}
    for resource in resources:
        for resource_field in resource.fields:
            field = main_config.fields[resource_field.name]
            if field.type == "table":
                if resource_field.name in fields:
                    raise errors.UserError(
                        f"{field} has different sub-fields in selected resources ({field.fields.keys()} vs. {fields[resource_field.name]})"
                    )
                else:
                    fields[resource_field.name] = list(field.fields.keys())
    return fields
