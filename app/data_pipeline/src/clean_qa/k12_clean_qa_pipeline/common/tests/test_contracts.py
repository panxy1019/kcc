import unittest

from clean_qa.k12_clean_qa_pipeline.common.contracts import (
    normalized_object_prefix,
    prefixes_overlap,
    resume_contract_matches,
    validated_bucket_name,
    validated_run_id,
)
from clean_qa.k12_clean_qa_pipeline.common.hashing import canonical_sha256


class ContractTests(unittest.TestCase):
    def test_original_input_and_output_cannot_overlap(self):
        self.assertTrue(prefixes_overlap("b", "raw", "b", "raw/output"))
        self.assertFalse(prefixes_overlap("b", "raw", "out", "raw/output"))

    def test_prompt_change_invalidates_resume(self):
        old = {"source": "a", "prompt": "v1"}
        marker = {"input_contract_sha256": canonical_sha256(old)}
        self.assertFalse(
            resume_contract_matches(marker, {"source": "a", "prompt": "v2"})
        )

    def test_identical_contract_resumes(self):
        contract = {"source": "a", "version": "v1"}
        marker = {"input_contract_sha256": canonical_sha256(contract)}
        self.assertTrue(resume_contract_matches(marker, contract))

    def test_storage_contract_normalizes_a_safe_prefix(self):
        self.assertEqual(
            normalized_object_prefix("/production/mineru/batch-002/", "output_prefix"),
            "production/mineru/batch-002",
        )
        self.assertEqual(validated_bucket_name("k12-mineru-output", "bucket"), "k12-mineru-output")
        self.assertEqual(validated_run_id("batch-002"), "batch-002")

    def test_storage_contract_rejects_unsafe_paths_and_ids(self):
        for value in ("", "/", "production/../other", "production//other"):
            with self.subTest(prefix=value):
                with self.assertRaises(ValueError):
                    normalized_object_prefix(value, "output_prefix")
        for value in ("k12/mineru", "K12-mineru-output", "ab"):
            with self.subTest(bucket=value):
                with self.assertRaises(ValueError):
                    validated_bucket_name(value, "bucket")
        with self.assertRaises(ValueError):
            validated_run_id("batch/../other")


if __name__ == "__main__":
    unittest.main()
