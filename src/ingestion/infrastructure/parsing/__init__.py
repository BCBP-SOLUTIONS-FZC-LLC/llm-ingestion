"""Document readers that run only inside the parser sandbox child (LLD 7.3, SEC-18).

Nothing outside ``child`` imports these modules: the parent process never opens an untrusted
document. They import the permissively licensed tools named in ``docs/build-tracker.md`` section
4b (PROVISIONAL until the parse scorecard, LLD 18.8), and the standard library.
"""
