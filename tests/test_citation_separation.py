"""
Global Two-Section Response & Citation Separation Tests

Verifies across all 5 assistant modes that:
  1. Source-Based Information keeps accurate (Source: doc, vN, Page P) citations.
  2. Additional AI Explanation (General AI-generated information) never carries PDF citations.
  3. Fabricated citations not present in retrieved_chunks are stripped.
  4. Historical and Compare modes preserve exact version citations.
  5. Data Analysis mode uses the same two-section structure without fabricating metrics.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

from src.generation.gemini_generator import GeminiGenerator


def _make_generator_with_mock_response(mock_text: str) -> GeminiGenerator:
    gen = GeminiGenerator.__new__(GeminiGenerator)
    gen.model_name = "gemini-3.5-flash-lite"
    mock_client = MagicMock()
    mock_client.models.generate_content.return_value = SimpleNamespace(text=mock_text)
    gen.client = mock_client
    return gen


def test_global_two_section_separation_in_learning_and_document_modes() -> None:
    chunks = [
        {
            "text": "Pipes allow unidirectional inter-process communication between related processes.",
            "metadata": {
                "document_name": "3RD UNIT.pdf",
                "version_number": 1,
                "version_id": "doc_unit3_v1",
                "page_number": 3,
                "chunk_index": 0,
            },
        }
    ]
    raw_llm_output = (
        "Source-Based Information\n"
        "IPC pipes provide unidirectional communication between related processes "
        "(Source: 3RD UNIT.pdf, v1, Page 3).\n\n"
        "Additional AI Explanation\n"
        "Think of a pipe like a tap filling a bucket with water that flows in one direction "
        "(Source: 3RD UNIT.pdf, v1, Page 3)."
    )

    for mode in ("document", "learning", "compare", "historical"):
        gen = _make_generator_with_mock_response(raw_llm_output)
        result = gen.generate_answer("Explain IPC pipes.", chunks, assistant_mode=mode)
        answer = result["answer"]
        assert "Source-Based Information" in answer
        src_part, ai_part = answer.split(
            "Additional AI Explanation (General AI-generated information)"
        )
        assert "(Source: 3RD UNIT.pdf, v1, Page 3)" in src_part
        assert "Source:" not in ai_part
        assert "3RD UNIT.pdf" not in ai_part


def test_fabricated_citation_is_stripped() -> None:
    chunks = [
        {
            "text": "Banker's Algorithm checks for a safe state.",
            "metadata": {
                "document_name": "OS Lab.pdf",
                "version_number": 2,
                "page_number": 1,
            },
        }
    ]
    raw_llm_output = (
        "Source-Based Information\n"
        "Banker's Algorithm checks for a safe state (Source: OS Lab.pdf, v2, Page 1). "
        "It was invented in 1965 (Source: FakeBook.pdf, v1, Page 99).\n\n"
        "Additional AI Explanation (General AI-generated information)\n"
        "No additional explanation is needed."
    )
    gen = _make_generator_with_mock_response(raw_llm_output)
    result = gen.generate_answer("What is Banker's Algorithm?", chunks, assistant_mode="document")

    assert "(Source: OS Lab.pdf, v2, Page 1)" in result["answer"]
    assert "FakeBook.pdf" not in result["answer"]


def test_data_analysis_mode_two_section_without_fabrication() -> None:
    gen = _make_generator_with_mock_response("unused")
    result = gen.generate_answer("Compute average", [], assistant_mode="data_analysis")
    assert "Source-Based Information" in result["answer"]
    assert "Additional AI Explanation (General AI-generated information)" in result["answer"]
    assert result["sources"] == []


def test_filename_with_parentheses_citation_is_preserved_intact() -> None:
    chunks = [
        {
            "text": "Deadlock Detection Algorithm.",
            "metadata": {
                "document_name": "OS Lab Programs list (1) (1).pdf",
                "version_number": 2,
                "page_number": 1,
            },
        }
    ]
    raw_llm_output = (
        "Source-Based Information\n"
        "Set 3 Q1 is Deadlock Detection (Source: OS Lab Programs list (1) (1).pdf, v2, Page 1).\n\n"
        "Additional AI Explanation\n"
        "Like checking a traffic jam (Source: OS Lab Programs list (1) (1).pdf, v2, Page 1)."
    )
    gen = _make_generator_with_mock_response(raw_llm_output)
    result = gen.generate_answer("What is Set 3 Q1?", chunks, assistant_mode="document")
    src_part, ai_part = result["answer"].split(
        "Additional AI Explanation (General AI-generated information)"
    )
    assert "(Source: OS Lab Programs list (1) (1).pdf, v2, Page 1)" in src_part
    assert "Source:" not in ai_part
    assert "OS Lab Programs list" not in ai_part
