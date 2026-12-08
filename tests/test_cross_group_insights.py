"""Exercise derived insights through real ingress, gateway admission and delivery."""

import asyncio
import json

import pytest

from astrbot_plugin_yingying_core.context import ContextRequest
from astrbot_plugin_yingying_core.contracts import Actor
from astrbot_plugin_yingying_core.memory.claims import Claims, ConsolidationBatch, SelfExperienceCandidate, Support
from astrbot_plugin_yingying_core.memory.evidence import Evidence
from baseline_replay import ReplayHarness, load_fixture, make_onebot_event


SOURCE = 'napcat/bot-2/group/group-456'
TARGET = 'napcat/bot-2/group/group-789'
ROOT_TEXT = '排查问题时我把记录整理完了，今晚终于复现了'
INSIGHT = '我后来发现，排查问题时先写清现象，更容易找到头绪'


@pytest.mark.parametrize('invalidate', [None, 'during_model', 'revision_before_send', 'withdraw_before_send'])
def test_cross_group_insight_on_normal_reply_path(tmp_path, monkeypatch, invalidate):
    async def scenario():
        harness = ReplayHarness(tmp_path, load_fixture())
        try:
            rt, plugin = await harness.start(
                enable_napcat=True, napcat_groups=('group-456', 'group-789'),
                napcat_m4_groups=('group-456',),
                memory_enabled=True, memory_extraction_v2_enabled=True,
                self_experience_enabled=True, unlimited=True,
            )
            db = rt.repository.connection

            async def ingest(key, text, *, group='group-456', directed=False):
                await plugin.ingress_event(make_onebot_event(
                    key, harness.event_sends, client=harness.onebot_client, text=text,
                    group=group, actor='member-a',
                    sender_name='小雨' if group == 'group-456' else '小林',
                    directed=directed, clock=harness.clock,
                ))
                harness.clock.advance(100)
                return db.execute('SELECT id FROM yy_evidence WHERE external_id=?', (key,)).fetchone()[0]

            public = await ingest('source-public', ROOT_TEXT)
            private = await ingest('source-private', '排查问题时走了另一个流程。这句话只留在私聊，别在群里提。')
            old = await ingest('source-old', '排查问题时翻到了很久以前的记录')
            claims = Claims(rt.repository, rt.clock, rt.payloads.read, emit_proposal_jobs=False)
            result = await claims.consolidate(ConsolidationBatch(
                command_id='generate-insights', expected_revision=0, scope=SOURCE,
                evidence_ids=(public, private), claims=(), self_experiences=(
                    SelfExperienceCandidate(topic='排查问题', text=INSIGHT, cross_scope=True,
                                            support=(Support(evidence_id=public, quote='记录整理完了'),)),
                    SelfExperienceCandidate(topic='排查问题的私事', text='我觉得排查问题时应先核对流程', cross_scope=True,
                                            support=(Support(evidence_id=private, quote='另一个流程'),)),
                ),
            ))
            granted, restricted = result['self_experience_ids']
            watermark = db.execute('SELECT revision FROM yy_memory_watermarks WHERE scope=?', (SOURCE,)).fetchone()[0]
            baseline = await claims.consolidate(ConsolidationBatch(
                command_id='generate-local-insight', expected_revision=watermark, scope=SOURCE,
                evidence_ids=(old,), claims=(), self_experiences=(
                    SelfExperienceCandidate(topic='排查问题的旧记录', text='我觉得排查问题时也能看看旧记录',
                                            support=(Support(evidence_id=old, quote='以前的记录'),)),
                ),
            ))
            historical, = baseline['self_experience_ids']
            assert dict(db.execute('SELECT id,cross_scope FROM yy_self_experiences')) == {
                granted: 1, restricted: 0, historical: 0,
            }
            actor = Actor(platform_instance='napcat', account_id='member-a', kind='member')
            irrelevant = rt.context.build(ContextRequest(
                purpose='chat', scope=TARGET, actor=actor, topic='天气凉快', input_cap=4000,
                persona_version='fixture', system_prompt='你是盈盈。', state_revision=0,
                current_message={'role': 'user', 'content': '天气凉快'},
            ), include_memory=True, include_self_experiences=True)
            assert not irrelevant.self_experience_refs

            async def withdraw():
                await Evidence(rt.repository, rt.clock).tombstone(
                    evidence_id=public, scope=SOURCE, expected_revision=1,
                    command_id='withdraw-insight-source',
                )

            http_complete = rt.gateway.adapter.complete
            if invalidate == 'during_model':
                async def after_first_response(request, session):
                    response = await http_complete(request, session)
                    if request.packet.self_experience_refs:
                        await withdraw()
                    return response

                monkeypatch.setattr(rt.gateway.adapter, 'complete', after_first_response)
                harness.http.push_text('这条带了失效的感悟')
            harness.http.push_text('可以先把现象列清楚。')
            await ingest('target-question', '排查问题时应该从哪里开始？', group='group-789', directed=True)
            while await rt.run_next(kinds=('ingress',)):
                pass
            requests = [json.dumps(item['messages'], ensure_ascii=False) for item in harness.http.requests]
            assert len(requests) == (2 if invalidate == 'during_model' else 1)
            assert INSIGHT in requests[0]
            for excluded in (ROOT_TEXT, '小雨', '我觉得排查问题时应先核对流程', '我觉得排查问题时也能看看旧记录'):
                assert all(excluded not in packet for packet in requests)
            if invalidate == 'during_model':
                assert INSIGHT not in requests[1]
                assert db.execute('SELECT result_redacted FROM yy_model_calls WHERE id IN '
                                  '(SELECT call_id FROM yy_model_self_experiences)').fetchone()[0] == 1
            assert db.execute('SELECT COUNT(*) FROM yy_speeches WHERE scope=?', (TARGET,)).fetchone()[0] == 1
            if invalidate == 'revision_before_send':
                db.execute('UPDATE yy_evidence SET revision=revision+1 WHERE id=?', (public,))
            elif invalidate == 'withdraw_before_send':
                await withdraw()
            await rt.send_next()
            texts = [sent['text'] for sent in harness.event_sends]
            assert texts == ([] if invalidate in ('revision_before_send', 'withdraw_before_send') else ['可以先把现象列清楚。'])
        finally:
            await harness.close()

    asyncio.run(scenario())
