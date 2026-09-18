import unittest

from clean_qa.mineru_dagster.definitions import definitions_for_profile


def job_names(profile: str) -> set[str]:
    return {job.name for job in definitions_for_profile(profile).resolve_all_job_defs()}


class ProfileDefinitionsTest(unittest.TestCase):
    def test_cpu_profile_exposes_existing_cpu_jobs_only(self):
        names = job_names("cpu")
        self.assertIn("cleaning_smoke_10_job", names)
        self.assertIn("cleanjopbstage1_10", names)
        self.assertNotIn("qwen_chat_job", names)
        self.assertNotIn("qwen_vllm_lifecycle_job", names)
        self.assertNotIn("qa_stage2_8_16", names)
        self.assertNotIn("k12_e2e_autoscale_nojudge_job", names)

    def test_full_profile_preserves_existing_job_catalog(self):
        names = job_names("full")
        self.assertIn("cleaning_smoke_10_job", names)
        self.assertIn("cleanjopbstage1_10", names)
        self.assertIn("qwen_chat_job", names)
        self.assertIn("qa_stage2_8_16", names)

    def test_unknown_profile_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "K12_PIPELINE_PROFILE"):
            definitions_for_profile("unexpected")
