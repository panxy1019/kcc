from .mineru_checks import MINERU_CHECKS
from .cleaning_checks import CLEANING_CHECKS
from .demo_checks import DEMO_CHECKS


ALL_CHECKS = [*MINERU_CHECKS, *CLEANING_CHECKS, *DEMO_CHECKS]

__all__ = ["ALL_CHECKS", "MINERU_CHECKS", "CLEANING_CHECKS", "DEMO_CHECKS"]
