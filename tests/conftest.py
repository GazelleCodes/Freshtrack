"""Shared pytest settings.

On GitHub (where FRESHTRACK_REQUIRE_ALL_TESTS=1 is set) a skipped test makes the whole run fail:
a green badge must mean that EVERY test ran, not that the data-dependent ones quietly skipped.
On your laptop nothing changes.
"""
import os


def pytest_sessionfinish(session, exitstatus):
    if os.environ.get("FRESHTRACK_REQUIRE_ALL_TESTS") != "1":
        return
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    skipped = len(reporter.stats.get("skipped", [])) if reporter else 0
    if skipped and exitstatus == 0:
        print(f"\n{skipped} test(s) were skipped. In CI every test must run, so this run fails.")
        session.exitstatus = 1