import unittest
from unittest.mock import Mock, patch

from fastapi.testclient import TestClient

import app
from retriever import Document


class RetrieveTest(unittest.TestCase):
    def setUp(self):
        self.retriever = Mock()
        self.retriever.invoke.return_value = [
            Document({"uniqueid": "42", "lc_url": "/page", "text": "passage", "title": "Page"})
        ]
        state = patch.multiple(app, create=True, ready=True, API_TOKEN="secret",
                               retriever=self.retriever, qa_chain=None, llm=None)
        state.start()
        self.addCleanup(state.stop)
        self.client = TestClient(app.root_app)
        self.addCleanup(self.client.close)
        self.headers = {"Authorization": "Bearer secret"}

    def test_get_returns_original_query_and_documents(self):
        response = self.client.get("/rag/retrieve", params={"query": "Why?"}, headers=self.headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {
            "query": "Why?", "count": 1,
            "documents": [{"id": "42", "url": "/page", "content": "passage", "title": "Page"}],
        })
        self.retriever.invoke.assert_called_once_with("Why?")

    def test_post_with_cookie_and_no_hits(self):
        self.client.cookies.set("token", "secret")
        self.retriever.invoke.return_value = []
        response = self.client.post("/rag/retrieve", json={"query": "unmatched"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"query": "unmatched", "count": 0, "documents": []})
        self.retriever.invoke.assert_called_once_with("unmatched")

    def test_auth_and_readiness(self):
        url = "/rag/retrieve"
        self.assertEqual(self.client.get(url, params={"query": "q"}).status_code, 401)
        response = self.client.post(url, json={"query": "q"}, headers={"Authorization": "Bearer bad"})
        self.assertEqual(response.status_code, 401)
        with patch.object(app, "ready", False):
            response = self.client.get(url, params={"query": "q"}, headers=self.headers)
            self.assertEqual(response.status_code, 503)
            self.assertFalse(response.json()["ready"])
        self.retriever.invoke.assert_not_called()

    def test_invalid_queries(self):
        url = "/rag/retrieve"
        for params in ({}, {"query": "  "}):
            self.assertEqual(self.client.get(url, params=params, headers=self.headers).status_code, 422)
        for body in ({}, {"query": ""}, {"query": 123}, ["query"]):
            self.assertEqual(self.client.post(url, json=body, headers=self.headers).status_code, 422)
        self.retriever.invoke.assert_not_called()
