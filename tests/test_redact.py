"""Masking of fake secrets. Every secret below is made up."""
from remediator import advice
from remediator.redact import redact

FAKE_AWS_KEY = "AKIAABCDEFGHIJKLMNOP"
FAKE_SECRET = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
FAKE_JWT = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl"


def gone(text, *secrets):
    out = redact(text, hosts=True)
    for s in secrets:
        assert s not in out, (s, out)
    return out


def test_connection_strings_lose_their_password():
    out = gone("could not connect to postgresql://admin:hunter2@db.internal.example.com:5432/ops",
               "hunter2", "admin:")
    assert "postgresql://***:***@" in out
    gone("jdbc:postgresql://h/db?user=u&password=hunter2&ssl=true", "hunter2")
    gone("dsn: host=h user=u password=hunter2 dbname=x", "hunter2")


def test_keys_tokens_and_headers_are_masked():
    gone(f"access key {FAKE_AWS_KEY} denied", FAKE_AWS_KEY)
    gone(f"aws_secret_access_key = {FAKE_SECRET}", FAKE_SECRET)
    gone("Authorization: Bearer abcdef0123456789abcdef", "abcdef0123456789abcdef")
    gone("Cookie: session=0123456789abcdef0123456789abcdef", "0123456789abcdef")
    gone(f"token {FAKE_JWT}", FAKE_JWT)
    gone("client_secret=s3cr3t-value-123 sent", "s3cr3t-value-123")
    gone("x-amz-security-token=FwoGZXIvYXdzEXAMPLE&x=1", "FwoGZXIvYXdzEXAMPLE")


def test_private_key_blocks_are_masked():
    pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAfake\n-----END RSA PRIVATE KEY-----"
    out = gone(f"key was {pem} ok", "MIIEowIBAAKCAQEAfake")
    assert "<private-key>" in out


def test_emails_addresses_and_hosts_are_masked_but_class_names_stay():
    out = gone("mail kim@example.org from 10.1.2.3 to s3.storage.example.com",
               "kim@example.org", "10.1.2.3", "s3.storage.example.com")
    assert "<email>" in out and "<ip>" in out and "<host>" in out
    keep = redact("java.net.ConnectException: Connection refused", hosts=True)
    assert "java.net.ConnectException" in keep
    assert "pyiceberg.exceptions.CommitFailedException" in redact(
        "pyiceberg.exceptions.CommitFailedException: x", hosts=True)


def test_hosts_are_kept_unless_asked():
    assert "storage.example.com" in redact("to s3.storage.example.com")


def test_the_advice_module_still_uses_the_same_masks():
    assert "hunter2" not in advice.redact("password=hunter2")
    assert len(redact("x y " * 2000, 100)) == 100
