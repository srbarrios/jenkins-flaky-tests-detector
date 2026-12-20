"""jenkins-flaky-tests-detector v2.

Reads the verdicts that jenkins-testops-exporter computes (GET /api/v1/tests),
keeps them, and asks an LLM only about the tests the exporter marks ambiguous.
"""

__version__ = "2.0.0"
