import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock
from pydantic import SecretStr
from shared.embedding_models import embedding_input_text, expected_embedding_dim
from shared.llm_routing import normalize_provider
from worker.cloudru_embeddings import CloudRuEmbeddingsClient

MODEL = "ai-sage/Giga-Embeddings-instruct-480M"

class CloudRuTests(unittest.IsolatedAsyncioTestCase):
    def settings(self):
        return SimpleNamespace(embeddings_provider="cloudru", gigachat_embeddings_model=MODEL, embed_dim=1024, cloudru_embeddings_api_key=SecretStr("test-placeholder"), cloudru_embeddings_api_base="https://foundation-models.api.cloud.ru/v1")

    def test_profile_and_provider(self):
        self.assertEqual(normalize_provider("cloudru"), "cloudru")
        self.assertEqual(expected_embedding_dim(MODEL), 1024)
        self.assertEqual(embedding_input_text(MODEL, "document"), "document")
        self.assertIn("\nQuery: query", embedding_input_text(MODEL, "query", purpose="query"))
        self.assertEqual(self.settings().embeddings_provider, "cloudru")

    def test_cloud_route_replaces_stale_embedding_provider(self):
        from shared.llm_control_plane import default_routing_policy_v2, refresh_policy_candidate_models_from_derived
        old=self.settings()
        old.embeddings_provider="gigachat"
        old.gigachat_embeddings_model="EmbeddingsGigaR"
        stale=default_routing_policy_v2(old)
        new=default_routing_policy_v2(self.settings())
        refreshed=refresh_policy_candidate_models_from_derived(stale,new)
        self.assertEqual([(c.provider,c.model) for c in refreshed.embeddings.candidates],[("cloudru",MODEL)])

    async def test_batch_order_and_input(self):
        api = SimpleNamespace(embeddings=SimpleNamespace(create=AsyncMock(return_value=SimpleNamespace(model=MODEL, usage=SimpleNamespace(prompt_tokens=12), data=[SimpleNamespace(index=1,embedding=[2.0]*1024), SimpleNamespace(index=0,embedding=[1.0]*1024)]))))
        client = CloudRuEmbeddingsClient(settings=self.settings(), client=api)
        vectors, tokens = await client.embed_batch(["one", "two"])
        self.assertEqual(tokens, 12)
        self.assertEqual(vectors[0][0], 1.0)
        self.assertEqual(api.embeddings.create.call_args.kwargs["input"], ["one", "two"])

    async def test_large_batch_keeps_all_vectors_in_order(self):
        api=SimpleNamespace(embeddings=SimpleNamespace(create=AsyncMock(return_value=SimpleNamespace(model=MODEL,usage=SimpleNamespace(prompt_tokens=128),data=[SimpleNamespace(index=i,embedding=[float(i+1)]*1024) for i in reversed(range(128))]))))
        result,tokens=await CloudRuEmbeddingsClient(settings=self.settings(),client=api).embed_batch([str(i) for i in range(128)])
        self.assertEqual(len(result),128)
        self.assertEqual(result[-1][0],128.0)
        self.assertEqual(tokens,128)

    async def test_reject_invalid_vector(self):
        for vector in ([1.0]*2560, [0.0]*1024, [float("nan")]*1024):
            api = SimpleNamespace(embeddings=SimpleNamespace(create=AsyncMock(return_value=SimpleNamespace(model=MODEL, usage=SimpleNamespace(prompt_tokens=1), data=[SimpleNamespace(index=0,embedding=vector)]))))
            with self.assertRaises(ValueError):
                await CloudRuEmbeddingsClient(settings=self.settings(),client=api).embed_batch(["text"])

    async def test_wrong_model_fails_before_request(self):
        settings=self.settings()
        settings.gigachat_embeddings_model="EmbeddingsGigaR"
        with self.assertRaises(ValueError): CloudRuEmbeddingsClient(settings=settings)

    def test_bounded_utf8_input_keeps_query_prefix(self):
        client=CloudRuEmbeddingsClient(settings=self.settings(),client=object())
        prepared=client.prepare("я"*20000,purpose="query")
        self.assertLessEqual(len(prepared.encode("utf8")), 8000)
        self.assertTrue(prepared.startswith("Instruct: "))
        self.assertIn("\nQuery: ",prepared)

if __name__ == "__main__": unittest.main()
