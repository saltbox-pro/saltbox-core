import pytest

from saltbox_core.utilities import audit


@pytest.mark.parametrize(
    ('action', 'severity'),
    [
        ('collection.create', 'low'),
        ('minion.update', 'low'),
        ('job.create', 'medium'),
        ('policy.update', 'medium'),
        ('task.export', 'medium'),
        ('master.configuration.update', 'high'),
        ('salt_key.accept', 'high'),
        ('minion.delete', 'high'),
        ('minion.bulk_delete', 'critical'),
        ('salt_key.accept_all', 'critical'),
        ('salt_key.reject_all', 'critical'),
        ('salt_key.delete_all', 'critical'),
    ],
)
@pytest.mark.asyncio
async def test_publish_severity(mocker, action, severity):
    mocker.patch.object(audit.broker, 'connect')
    publish = mocker.patch.object(audit.publisher, 'publish')
    await audit.publish_action(action, audit.AuditResourceType.UNKNOWN, '/test')
    assert publish.await_args.args[0].severity == severity
