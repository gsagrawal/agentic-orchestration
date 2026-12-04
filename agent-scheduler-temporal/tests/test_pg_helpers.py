"""The Postgres test helpers themselves: connection strings for external servers."""
import pytest

from tests import pg


def test_with_database_keeps_the_administrators_credentials_and_options():
    assert pg.with_database("postgresql://admin:p%40ss@db.example:5432/postgres?sslmode=require", "t_1") == \
        "postgresql://admin:p%40ss@db.example:5432/t_1?sslmode=require"
    with pytest.raises(ValueError):
        pg.with_database("host=localhost dbname=postgres", "t_1")  # not a URL


def test_a_service_role_gets_its_own_password_from_the_environment_never_the_administrators(monkeypatch):
    monkeypatch.delenv("TEST_PG_PASSWORD_AUDIT_WRITER", raising=False)
    admin = "postgresql://admin:adminpw@db.example:5432/postgres"
    assert pg.with_user(admin, "audit_writer", "t_1") == "postgresql://audit_writer@db.example:5432/t_1"  # none: the trust-authenticated cluster
    monkeypatch.setenv("TEST_PG_PASSWORD_AUDIT_WRITER", "w:r/it er")
    url = pg.with_user(admin, "audit_writer", "t_1")
    assert url == "postgresql://audit_writer:w%3Ar%2Fit%20er@db.example:5432/t_1" and "adminpw" not in url


def test_a_service_role_url_keeps_the_connection_options_but_not_the_administrators_login(monkeypatch):
    monkeypatch.delenv("TEST_PG_PASSWORD_AUDIT_WRITER", raising=False)
    admin = "postgresql://admin:adminpw@localhost/postgres?port=5434&sslmode=require&password=adminpw&passfile=/home/a/.pgpass"
    url = pg.with_user(admin, "audit_writer", "t_1")
    assert url == "postgresql://audit_writer@localhost/t_1?port=5434&sslmode=require"  # the same server, none of the administrator's credentials


def test_retained_options_keep_their_original_encoding(monkeypatch):
    monkeypatch.delenv("TEST_PG_PASSWORD_AUDIT_WRITER", raising=False)
    admin = "postgresql://admin:pw@h/postgres?options=-c%20statement_timeout%3D5000&application_name=a+b&pass%66ile=/x"
    url = pg.with_user(admin, "audit_writer", "t_1")
    assert url == "postgresql://audit_writer@h/t_1?options=-c%20statement_timeout%3D5000&application_name=a+b"  # %20 stays %20, + stays +, an encoded admin-only name is still dropped
