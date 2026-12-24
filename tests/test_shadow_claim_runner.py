import asyncio
import pytest
from types import SimpleNamespace
from unittest.mock import AsyncMock
from scripts.shadow_claim_evidence import RecordedClient, digest, save


async def test_new_build_never_replays_an_inflight_request(tmp_path):
    kwargs = {"system": "isolated", "user": "test"}
    key = digest({"route": "route", "request": kwargs})
    save(tmp_path / f"{key}.json", {"state": "inflight", "key": key})
    client = SimpleNamespace(chat=AsyncMock())
    with pytest.raises(RuntimeError, match="unknown_previous_request_outcome"):
        await RecordedClient(client, tmp_path, "route").chat(**kwargs)
    client.chat.assert_not_awaited()

def test_parallel_identical_requests_are_sent_once(tmp_path):
    class Client:
        calls=0
        async def chat(self,**kwargs):
            self.calls+=1
            await asyncio.sleep(.01)
            return SimpleNamespace(content='{}',finish_reason='stop')
    async def run():
        client=Client()
        recorder=RecordedClient(client,tmp_path,'route')
        await asyncio.gather(recorder.chat(system='x'),recorder.chat(system='x'))
        assert client.calls==1
    asyncio.run(run())
