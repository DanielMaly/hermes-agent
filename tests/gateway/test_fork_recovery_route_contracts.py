"""Current-upstream route and lifecycle boundaries retained by the fork port."""
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tests.gateway.test_channel_model_bindings import _make_runner, _make_source, _patch_runtime


def test_channel_provider_keeps_upstream_capabilities(monkeypatch):
    from gateway.run import _resolve_channel_binding_runtime_kwargs
    runtime = dict(provider='custom', api_key='test-key', base_url='https://bound.test/v1',
                   capabilities={'vision': False}, request_overrides={'temperature': 0.2})
    monkeypatch.setattr('hermes_cli.runtime_provider.resolve_runtime_provider', lambda **kw: runtime)
    resolved = _resolve_channel_binding_runtime_kwargs({'provider': 'custom', 'model': 'bound'})
    assert resolved['capabilities'] == {'vision': False}
    assert resolved['request_overrides'] == {'temperature': 0.2}


def test_channel_provider_auth_failure_does_not_fall_back(monkeypatch):
    from gateway.run import _resolve_channel_binding_runtime_kwargs
    from hermes_cli.auth import AuthError
    def fail(**kw):
        raise AuthError('No credential for bound provider', provider='openrouter')
    monkeypatch.setattr('hermes_cli.runtime_provider.resolve_runtime_provider', fail)
    with pytest.raises(RuntimeError):
        _resolve_channel_binding_runtime_kwargs({'provider': 'openrouter', 'model': 'bound'})


@pytest.mark.parametrize('same_route', [True, False])
def test_channel_binding_auth_notice_tracks_final_route(same_route):
    from tests.gateway.test_pre_agent_primary_auth_failure import _run, _ctx, _AgentWithRoute, _FALLBACK
    from tests.gateway.test_pre_agent_fallback_notice import _runner_with_real_runtime_resolution
    ctx = _ctx(_AgentWithRoute)
    ctx.channel_model_binding = {'provider': 'anthropic', 'model': 'bound'}
    bound = {**_FALLBACK}
    if not same_route:
        bound.update(api_key='different-account', base_url='https://bound.test/v1')
    agent = _run(_runner_with_real_runtime_resolution(), ctx,
                 patch('gateway.run._resolve_channel_binding_runtime_kwargs', return_value=bound))
    assert (agent._primary_auth_failure is not None) == same_route
    assert agent.base_url == bound['base_url']
    # Explicit provider binding replaces the default route, so a default-route fallback notice never leaks (#167360).
    assert not agent._pre_agent_fallback and agent._pre_agent_primary_route is None
    assert not getattr(agent, '_pending_fallback_notice', None)


def test_clearing_session_override_reveals_binding(monkeypatch):
    runner = _make_runner()
    key = 'agent:main:discord:thread:12345'
    binding = {'model': 'bound', 'provider': 'openrouter'}
    _patch_runtime(monkeypatch, channel_runtime=lambda binding: dict(provider='openrouter', api_key='bound-key'))
    runner._session_model_overrides[key] = dict(model='session', provider='anthropic', api_key='override-key')
    assert runner._resolve_session_agent_runtime(source=_make_source(), session_key=key,
                                                channel_model_binding=binding)[0] == 'session'
    runner._session_model_overrides.pop(key)
    assert runner._resolve_session_agent_runtime(source=_make_source(), session_key=key,
                                                channel_model_binding=binding)[0] == 'bound'


def test_launch_policy_route_is_not_replaced_by_binding(monkeypatch):
    runner = _make_runner()
    policy = SimpleNamespace()
    monkeypatch.setattr('gateway.session_policy.policy_for_source', lambda *_: policy)
    monkeypatch.setattr('gateway.run_turn_prepare._resolve_policy_agent_runtime',
                        lambda *_a, **_kw: ('policy', {'provider': 'custom'}))
    assert runner._resolve_session_agent_runtime(source=_make_source(),
                                                channel_model_binding={'model': 'bound'}) == (
        'policy', {'provider': 'custom'})
