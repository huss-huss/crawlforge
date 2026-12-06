# Render from the repo root: `vhs docs/demo.tape` (crawls books.toscrape.com, a sandbox built for scraping practice)
Output docs/demo.gif
Set Shell "bash"
Set FontSize 15
Set Width 1200
Set Height 640
Set Padding 18
Set Theme "Catppuccin Mocha"
Set TypingSpeed 35ms

Hide
Type "export PS1='$ ' PATH=$PWD/.venv/bin:$PATH; D=$(mktemp -d); ln -s $PWD/examples $D/examples; cd $D; clear" Enter
Show

Type "# Crawl a scraping sandbox: 8 workers, per-domain rate limit, robots.txt, retries, DLQ" Enter
Type "crawlforge run examples/books.py --sink jsonl:out/books.jsonl --concurrency 8 --max-requests 60 --plain-logs 2>&1 | grep INFO" Enter
Wait+Screen@60s /crawl finished/
Sleep 1s
Type "# Pydantic-validated items" Enter
Type "head -4 out/books.jsonl | jq -c '{title, price, rating, in_stock}'" Enter
Sleep 2.5s
Type "# Run stats: retries, dead letters, rejects, status codes" Enter
Type "crawlforge stats --file .crawlforge/stats.json | head -18" Enter
Sleep 4s
