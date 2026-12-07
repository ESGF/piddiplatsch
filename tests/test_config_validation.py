import pytest

from piddiplatsch.config import config
from piddiplatsch.config.config import Config
from piddiplatsch.config.schema import (
    ConsumerConfig,
    LoggingConfig,
    LookupConfig,
    ProjectPluginConfig,
    validate_config,
)
from piddiplatsch.core.models import strict_mode
from piddiplatsch.lookup.api import get_lookup
from piddiplatsch.lookup.base import DummyLookup
from piddiplatsch.lookup.stac import STACLookup


def _base_config():
    return {
        "consumer": {"projects": ["cmip6"], "topic": "CMIP6"},
        "handles": {
            "default": "test",
            "profiles": {
                "test": {
                    "backend": "rest",
                    "server_url": "https://handles.example.test",
                    "prefix": "21.TEST",
                    "username": "300:21.TEST/testuser",
                    "password": "testpass",
                }
            },
        },
        # Disable lookups unless explicitly tested
        "lookup": {"enabled": False},
    }


def test_production_defaults_stop_on_first_error():
    assert "max_errors" not in Config().get("consumer")
    assert "max_errors" not in ConsumerConfig.model_fields
    assert ProjectPluginConfig().max_errors == 1
    assert Config().get_mapping_max_errors("cmip6plus") == 1


def test_project_priorities_default_to_equal_weights():
    settings = Config()
    assert ProjectPluginConfig().priority == 100
    for project in ("cmip6", "cmip6plus", "cmip7", "cordex-cmip6", "obs4mips"):
        assert settings.get_sync_priority(project) == 100
    settings._set("plugins", "cmip7", {})
    assert settings.get_sync_priority("cmip7") == 100


@pytest.mark.parametrize("priority", [0, 1, 100, 255])
def test_project_priority_accepts_integer_weights(priority):
    settings = Config()
    settings._set("plugins", "cmip7", {"priority": priority})
    assert settings.get_sync_priority("cmip7") == priority
    assert settings.get_sync_priority("cmip6") == 100


@pytest.mark.parametrize("priority", [-1, 256, 1.5, "100", True, None])
def test_project_priority_rejects_invalid_weights(priority):
    data = _base_config()
    data["plugins"] = {"cmip6": {"priority": priority}}
    errors, _ = validate_config(data)
    assert any("plugins.cmip6.priority" in error for error in errors)
    settings = Config()
    settings._set("plugins", "cmip6", {"priority": priority})
    with pytest.raises(ValueError):
        settings.get_sync_priority("cmip6")


@pytest.mark.parametrize("limit", [-1, 0, 1, 10000])
def test_project_mapping_error_limit_is_project_specific(limit):
    settings = Config()
    settings._set("plugins", "cmip6plus", {"max_errors": limit})
    assert settings.get_mapping_max_errors("cmip6plus") == limit
    assert settings.get_mapping_max_errors("cmip6") == 1
    assert ProjectPluginConfig(max_errors=limit).max_errors == limit


def test_project_mapping_error_limit_rejects_invalid_negative_value():
    with pytest.raises(ValueError):
        ProjectPluginConfig(max_errors=-2)


def test_consumer_error_limit_is_rejected_with_migration_guidance():
    data = _base_config()
    data["consumer"]["max_errors"] = 10000
    errors, _warnings = validate_config(data)
    assert any("[consumer].max_errors is not supported" in error for error in errors)
    assert any("[plugins.<project>].max_errors" in error for error in errors)


@pytest.mark.parametrize(
    "section, value, message",
    [
        ("handle", {"prefix": "21.OLD"}, "handles.profiles"),
        ("cmip6", {"max_parts": 3}, "plugins.cmip6"),
        ("stats", {"history_minutes": 60}, "history_minutes is not supported"),
    ],
)
def test_removed_sections_and_monitoring_option_are_rejected(section, value, message):
    data = _base_config()
    data["kafka"] = {"bootstrap.servers": "localhost:9092"}
    data[section] = value
    errors, _ = validate_config(data)
    assert any(message in error for error in errors)


@pytest.mark.parametrize(
    "key", ["transient", "stop_on_transient_skip", "transient_retries"]
)
def test_removed_transient_options_are_rejected(key):
    data = _base_config()
    data["kafka"] = {"bootstrap.servers": "localhost:9092"}
    data["consumer"][key] = {} if key == "transient" else 1
    errors, _ = validate_config(data)
    assert any(f"[consumer].{key} is not supported" in error for error in errors)


def test_config_layers_merge_defaults_then_site_then_local(tmp_path):
    site_config = tmp_path / "etc" / "piddi.toml"
    site_config.parent.mkdir()
    site_config.write_text(
        '[consumer]\noutput_dir = "/var/lib/piddi"\n'
        '[kafka]\n"group.id" = "site-group"\n'
    )
    local_config = tmp_path / "custom.toml"
    local_config.write_text('[consumer]\noutput_dir = "local-outputs"\n')

    layered = Config()
    layered.load_config_layers(local_config, site_config)

    assert layered.get("consumer", "topic") == "CMIP6"
    assert layered.get("kafka", "group.id") == "site-group"
    assert layered.get("consumer", "output_dir") == "local-outputs"


def test_config_layers_ignore_missing_optional_files(tmp_path):
    layered = Config()

    layered.load_config_layers(
        tmp_path / "missing-local.toml", tmp_path / "missing-site.toml"
    )

    assert layered.get("consumer", "output_dir") == "outputs"


def test_logging_level_accepts_warn_alias():
    logging_config = LoggingConfig.model_validate({"level": "warn"})

    assert logging_config.level == "WARNING"


def test_invalid_logging_level_is_reported():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["logging"] = {"level": "verbose"}

    errors, _ = validate_config(cfg)

    assert any("logging.level" in error for error in errors)


def test_lookup_is_disabled_by_default():
    assert LookupConfig().enabled is False
    assert LookupConfig().backend == "catalog"


def test_lookup_without_enabled_flag_uses_dummy_backend():
    config._set("lookup", None, {})

    assert isinstance(get_lookup(), DummyLookup)


def test_project_stac_settings_override_global_defaults():
    config._set(
        "stac",
        None,
        {
            "base_url": "https://stac.example.test",
            "timeout": 10,
            "collection": "GLOBAL",
        },
    )
    config._set("plugins", "cmip7", {"stac": {"collection": "CMIP7"}})

    assert config.get_stac("cmip7") == {
        "base_url": "https://stac.example.test",
        "timeout": 10,
        "collection": "CMIP7",
    }


def test_stac_lookup_uses_project_collection():
    config._set("lookup", None, {"enabled": True, "backend": "stac"})
    config._set("stac", None, {"base_url": "https://stac.example.test"})
    config._set("plugins", "cmip7", {"stac": {"collection": "CMIP7"}})

    lookup = get_lookup("cmip7")

    assert isinstance(lookup, STACLookup)
    assert lookup.stac_url == "https://stac.example.test"
    assert lookup.collection == "CMIP7"


def test_jsonl_is_not_a_selectable_publication_backend():
    cfg = _base_config()
    cfg["handles"]["profiles"]["test"]["backend"] = "jsonl"

    errors, _ = validate_config(cfg)

    assert any("handles" in error for error in errors)


def test_invalid_bootstrap_servers_format():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost"}  # missing :port
    errors, _ = validate_config(cfg)
    assert errors, "Expected errors for invalid bootstrap.servers format"
    assert any(
        "bootstrap.servers" in e and "host:port" in e for e in errors
    ), f"Unexpected errors: {errors}"


def test_valid_bootstrap_servers_format():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    errors, _ = validate_config(cfg)
    assert not errors, f"Did not expect errors: {errors}"


def test_lookup_stac_requires_base_url():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["lookup"] = {"enabled": True, "backend": "stac"}
    # omit [stac].base_url
    errors, _ = validate_config(cfg)
    assert errors, "Expected error for missing [stac].base_url"
    assert any(
        "[stac].base_url" in e for e in errors
    ), f"Missing base_url error not found in: {errors}"


@pytest.mark.parametrize("backend", ["es", "elasticsearch"])
def test_removed_elasticsearch_lookup_backend_is_rejected(backend):
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["lookup"] = {"enabled": True, "backend": backend}
    cfg["elasticsearch"] = {
        "base_url": "https://old-index.example.test",
        "index": "handles",
    }
    errors, _ = validate_config(cfg)
    assert any("lookup.backend" in error for error in errors)
    config._set("lookup", None, cfg["lookup"])
    with pytest.raises(ValueError, match="Unknown lookup backend"):
        get_lookup()


def test_projects_must_not_be_empty_or_duplicated():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["consumer"]["projects"] = []
    errors, _ = validate_config(cfg)
    assert any("projects" in error and "empty" in error for error in errors)

    cfg["consumer"]["projects"] = ["cmip6", "CMIP6"]
    errors, _ = validate_config(cfg)
    assert any("projects" in error and "duplicates" in error for error in errors)


def test_projects_are_required():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    del cfg["consumer"]["projects"]

    errors, _ = validate_config(cfg)

    assert any("projects" in error and "required" in error for error in errors)


def test_processor_setting_is_rejected():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["consumer"]["processor"] = "cmip6"

    errors, _ = validate_config(cfg)

    assert any("processor is not supported" in error for error in errors)


def test_schema_is_strict_by_default():
    config._set("schema", None, {})

    assert strict_mode() is True


def test_named_handle_profiles_can_be_selected_per_project():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["handles"] = {
        "default": "mock",
        "profiles": {
            "mock": {
                "server_url": "http://localhost:8000",
                "prefix": "21.TEST",
                "username": "300:21.TEST/testuser",
                "password": "testpass",
            },
            "dkrz-test": {
                "server_url": "https://handles.example.test",
                "prefix": "21.T14995",
                "username": "300:21.T14995/tester",
                "password": "secret",
            },
        },
    }
    cfg["plugins"] = {"cmip6": {"handle": "dkrz-test"}}

    errors, _ = validate_config(cfg)

    assert errors == []


def test_project_rejects_unknown_handle_profile():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["handles"] = {
        "default": "mock",
        "profiles": {
            "mock": {
                "server_url": "http://localhost:8000",
                "prefix": "21.TEST",
                "username": "testuser",
                "password": "testpass",
            }
        },
    }
    cfg["plugins"] = {"cmip6": {"handle": "missing"}}

    errors, _ = validate_config(cfg)

    assert any("unknown Handle profile 'missing'" in error for error in errors)


def test_handle_profile_resolution_uses_project_selection():
    config._set(
        "handles",
        None,
        {
            "default": "mock",
            "defaults": {
                "backend": "rest",
                "verify_https": True,
                "timeout": 10,
            },
            "profiles": {
                "mock": {"prefix": "21.TEST"},
                "dkrz-test": {"prefix": "21.T14995", "timeout": 20},
            },
        },
    )
    config._set("plugins", None, {"cmip6": {"handle": "dkrz-test"}})

    assert config.get_handle(project="cmip6")["prefix"] == "21.T14995"
    assert config.get_handle(project="cmip6")["backend"] == "rest"
    assert config.get_handle(project="cmip6")["timeout"] == 20
    assert config.get_handle(project="cmip7")["prefix"] == "21.TEST"
    assert config.get_handle(project="cmip7")["timeout"] == 10


def test_handle_profile_validation_applies_common_defaults():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["handles"] = {
        "default": "mock",
        "defaults": {
            "backend": "rest",
            "server_url": "http://localhost:8000",
            "username": "testuser",
            "password": "testpass",
            "verify_https": True,
            "timeout": 10,
        },
        "profiles": {"mock": {"prefix": "21.TEST"}},
    }

    errors, _ = validate_config(cfg)

    assert errors == []


@pytest.mark.parametrize("profile", [None, "alternate"])
def test_plugins_share_handle_service_with_distinct_prefixes(profile):
    shared = _base_config()["handles"]["profiles"]["test"]
    config._set(
        "handles",
        None,
        {
            "default": "shared",
            "defaults": shared,
            "profiles": {
                "shared": {},
                "alternate": {"server_url": "https://alternate.example.test"},
            },
        },
    )
    config._set(
        "plugins",
        None,
        {
            "cmip6": {"handle_prefix": "21.CMIP6"},
            "cmip7": {"handle": "shared", "handle_prefix": "21.CMIP7"},
        },
    )

    cmip6 = config.get_handle(project="cmip6", profile=profile)
    cmip7 = config.get_handle(project="cmip7", profile=profile)
    assert cmip6["prefix"] == "21.CMIP6"
    assert cmip7["prefix"] == "21.CMIP7"
    assert cmip6["username"] == cmip7["username"] == shared["username"]
    expected_url = "https://alternate.example.test" if profile else shared["server_url"]
    assert cmip6["server_url"] == cmip7["server_url"] == expected_url
    assert config.get_handle()["prefix"] == "21.TEST"
    assert config.get_handle(project="cmip6plus")["prefix"] == "21.TEST"
    assert shared["prefix"] == "21.TEST"


@pytest.mark.parametrize("prefix", ["", " ", "21.INVALID PREFIX", 123])
def test_plugin_handle_prefix_rejects_invalid_values(prefix):
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["plugins"] = {"cmip6": {"handle_prefix": prefix}}

    errors, _ = validate_config(cfg)

    assert any("plugins.cmip6.handle_prefix" in error for error in errors)


def test_plugin_handle_prefix_validation():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["handles"] = {
        "default": "shared",
        "profiles": {"shared": cfg["handles"]["profiles"]["test"]},
    }
    cfg["plugins"] = {
        "cmip6": {"handle_prefix": "21.CMIP6"},
        "cmip7": {"handle": "shared", "handle_prefix": "21.CMIP7"},
    }

    errors, _ = validate_config(cfg)

    assert errors == []


@pytest.mark.parametrize("value", [True, False, "false", "true", 1, None])
def test_force_dataset_pid_requires_a_boolean(value):
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["plugins"] = {"cmip7": {"force_dataset_pid": value}}

    errors, _ = validate_config(cfg)

    if isinstance(value, bool):
        assert not errors
    else:
        assert any("plugins.cmip7.force_dataset_pid" in error for error in errors)


def test_catalog_lookup_requires_no_remote_stac_endpoint():
    cfg = _base_config()
    cfg["kafka"] = {"bootstrap.servers": "localhost:39092"}
    cfg["lookup"] = {"enabled": True, "backend": "catalog"}
    errors, _ = validate_config(cfg)
    assert errors == []
