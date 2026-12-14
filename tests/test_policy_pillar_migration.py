import base64
import importlib
import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from textwrap import dedent

import pytest
from bson import ObjectId
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from saltbox_sdk.migrations.exceptions import MigrationError

MIGRATION_MODULE = 'saltbox_core.tasks.migrations.0005_split_tasks_and_policies'
migration = importlib.import_module(MIGRATION_MODULE)

# Fixed v1 test vector for the legacy task target, with KEK bytes 0..31.
POLICY_ID = ObjectId('0123456789abcdef01234567')
KEK_B64 = 'AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8='
KID = 'migration-test'


def legacy_secret():
    return {
        '_id': ObjectId(),
        'name': 'secret',
        'is_secret': True,
        'tgt_type': 'task',
        'tgt_id': POLICY_ID,
        'pillarenv': f'task:{POLICY_ID}',
        'value': {
            '$enc': {
                'v': 1,
                'alg': 'A256GCM',
                'kid': KID,
                'nonce_b64': 'AAECAwQFBgcICQoL',
                'ct_b64': 'LDkkvhy+Vuia8GlvbnLNMRrlNp+5H+fLegQeVA==',
                'dek_wrap_alg': 'A256GCM',
                'dek_wrap_nonce_b64': 'DA0ODxAREhMUFRYX',
                'dek_wrapped_b64': 'h+B0xGRs5UsgPF3Bgpk391oN4OL9dzKinKT/5OeiwfrllaSP8IoovdErym7fa1Mk',
            },
        },
    }


def decrypt_policy_secret(doc):
    envelope = doc['value']['$enc']
    assert envelope['v'] == 1
    assert envelope['kid'] == KID
    assert envelope['alg'] == envelope['dek_wrap_alg'] == 'A256GCM'
    aad = f'policy:{POLICY_ID}:policy:{POLICY_ID}:{doc["name"]}'
    key = AESGCM(base64.b64decode(KEK_B64)).decrypt(
        base64.b64decode(envelope['dek_wrap_nonce_b64']),
        base64.b64decode(envelope['dek_wrapped_b64']),
        f'pillars-dek:{KID}:{aad}'.encode(),
    )
    nonce = base64.b64decode(envelope['nonce_b64'])
    ciphertext = base64.b64decode(envelope['ct_b64'])
    return json.loads(AESGCM(key).decrypt(nonce, ciphertext, aad.encode()))


def test_migration_loads_without_application_pillars_or_settings():
    # conftest imports the current application in the pytest process.
    code = dedent(f"""
        import importlib
        import sys

        sys.modules['saltbox_core.config'] = None
        sys.modules['saltbox_core.pillars'] = None
        importlib.import_module({MIGRATION_MODULE!r})
    """)
    subprocess.run([sys.executable, '-B', '-c', code], cwd=Path(__file__).resolve().parents[1], check=True)  # noqa: S603


@pytest.mark.asyncio
async def test_migrate_policy_pillars_preserves_values_and_skips_other_targets(mocked_db, monkeypatch):
    monkeypatch.setenv('PILLARS_KEK_B64', KEK_B64)
    monkeypatch.setenv('PILLARS_KID', KID)
    policy_id, task_id = POLICY_ID, ObjectId()
    now = datetime.now(UTC)
    plain = {
        '_id': ObjectId(),
        'name': 'plain',
        'tgt_type': 'task',
        'tgt_id': policy_id,
        'pillarenv': f'task:{policy_id}',
        'value': {'list': [1, 2]},
        'created': now,
        'modified': now,
    }
    secret = legacy_secret()
    legacy_plaintext = {**plain, '_id': ObjectId(), 'name': 'legacy', 'is_secret': True, 'value': {'ключ': [None, 1]}}
    task = {**plain, '_id': ObjectId(), 'tgt_id': task_id, 'pillarenv': f'task:{task_id}'}
    template = {**plain, '_id': ObjectId(), 'tgt_type': 'task_tpl', 'pillarenv': f'task_tpl:{policy_id};user:test'}
    collection = mocked_db['pillars']
    await collection.insert_many([plain, secret, legacy_plaintext, task, template])
    before = {doc['_id']: doc for doc in mocked_db.db.pillars.find()}

    await migration._migrate_policy_pillars(collection, [policy_id])

    after = {doc['_id']: doc for doc in mocked_db.db.pillars.find()}
    target = {'tgt_type': 'policy', 'pillarenv': f'policy:{policy_id}'}
    assert after[plain['_id']] == {**before[plain['_id']], **target}
    moved_secret = after[secret['_id']]
    assert moved_secret == {**before[secret['_id']], **target, 'value': moved_secret['value']}
    assert decrypt_policy_secret(moved_secret) == 'test value'
    assert decrypt_policy_secret(after[legacy_plaintext['_id']]) == before[legacy_plaintext['_id']]['value']
    for other in (task, template):
        assert after[other['_id']] == before[other['_id']]

    await migration._migrate_policy_pillars(collection, [policy_id])
    assert {doc['_id']: doc for doc in mocked_db.db.pillars.find()} == after


@pytest.mark.asyncio
async def test_public_pillar_migrates_without_encryption_key(mocked_db, monkeypatch):
    monkeypatch.setenv('PILLARS_KEK_B64', '')
    pillar = {'_id': ObjectId(), 'name': 'public', 'tgt_type': 'task', 'tgt_id': POLICY_ID, 'value': 42}
    collection = mocked_db['pillars']
    await collection.insert_one(pillar)

    await migration._migrate_policy_pillars(collection, [POLICY_ID])

    assert await collection.find_one({'_id': pillar['_id']}) == {
        **pillar,
        'tgt_type': 'policy',
        'pillarenv': f'policy:{POLICY_ID}',
    }


@pytest.mark.asyncio
@pytest.mark.parametrize('bad_kek', ['invalid base64!', base64.b64encode(bytes(32)).decode()])
async def test_secret_can_be_retried_after_fixing_key(mocked_db, monkeypatch, bad_kek):
    monkeypatch.setenv('PILLARS_KEK_B64', bad_kek)
    monkeypatch.setenv('PILLARS_KID', KID)
    collection = mocked_db['pillars']
    secret = legacy_secret()
    await collection.insert_one(secret)
    before = await collection.find_one({'_id': secret['_id']})

    with pytest.raises(MigrationError):
        await migration._migrate_policy_pillars(collection, [POLICY_ID])
    assert await collection.find_one({'_id': secret['_id']}) == before

    monkeypatch.setenv('PILLARS_KEK_B64', KEK_B64)
    await migration._migrate_policy_pillars(collection, [POLICY_ID])
    moved = await collection.find_one({'_id': secret['_id']})
    assert moved['tgt_type'] == 'policy'
    assert moved['pillarenv'] == f'policy:{POLICY_ID}'
    assert decrypt_policy_secret(moved) == 'test value'
