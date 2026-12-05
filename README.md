# Scheduled Jobs

<!-- BEGIN GENERATED FROM jobs.yml: edit jobs.yml and run `python tools/manifest.py` -->

## Active

Scheduled by the GitHub Actions workflow in the Workflow column (see `jobs.yml`).

| Name | Type | Frequency | Description | Workflow |
| --- | --- | --- | --- | --- |
| `apple-app-store.py` | Python | Daily | Scrapes top 100 free Finance apps from the [Apple App Store](https://apps.apple.com/us/charts/iphone/finance-apps/6015?chart=top-free), dumps to S3. | `job_1` |
| `apple-app-store-charts.py` | Python | Daily | Collects the top 100 free, paid, and grossing iPhone Finance apps, with rank, from Apple's [iTunes RSS feed](https://itunes.apple.com/us/rss/topfreeapplications/limit=100/genre=6015/json), dumps to S3. | `job_1` |
| `apple-podcast-charts.py` | Python | Daily | Collects the Apple Podcasts top 100 shows overall and in each of 18 categories from the [iTunes RSS feed](https://itunes.apple.com/us/rss/toppodcasts/limit=100/json), plus the top 100 episodes from the [v2 feed](https://rss.marketingtools.apple.com/api/v2/us/podcasts/top/100/podcast-episodes.json), dumps to S3. | `job_1` |
| `freddie-mac-rates.py` | Python | Daily | Scrapes mortgage rates published on the home page of [Freddie Mac](https://www.freddiemac.com/), dumps to S3. | `job_1` |
| `newsapi-top-headlines.py` | Python | Daily | Collects the top headlines from the day from the [News API](https://newsapi.org/), dumps to S3. | `job_1` |
| `spotify-podcast-charts.py` | Python | Daily | Collects the Spotify [podcast charts](https://podcastcharts.byspotify.com/), dumps to S3. | `job_1` |
| `kworb-scrape.py` | Python | Daily | Grabs [kworb](https://kworb.net/) artist, listener, and chart objects, dumps to S3. | `job_1` |
| `nyc-311-requests.py` | Python | Daily | Scrapes the 5,000 latest NYC 311 requests, dumps to S3. | `job_1` |
| `nyc-restaurant-grades.py` | Python | Daily | Snapshots every restaurant in NYC DOHMH's [restaurant inspection results](https://data.cityofnewyork.us/Health/DOHMH-New-York-City-Restaurant-Inspection-Results/43nn-pn8j) (~31,500) with its current and previous letter grade, score, and inspection dates, so grade changes show up between snapshots, dumps to S3. | `job_1` |
| `s3-snapshots.py` | Python | Daily | Saves snapshot of all files and directories within S3 bucket, dumps to S3. | `job_1` |
| `mormon-reddit-submissions.py` | Python | Daily | Grabs the latest 250 posts across the ["mormon"](https://www.reddit.com/r/mormon/) subreddits, dumps to S3. | `job_1` |
| `wikipedia-daily-metrics.py` | Python | Daily | Collects the previous day's most-viewed Wikipedia articles from the [Wikimedia pageviews API](https://wikimedia.org/api/rest_v1/), dumps to S3. | `job_1` |
| `go-fund-me.py` | Python | Daily | Collects stats for the first three featured fundraisers on [GoFundMe](https://www.gofundme.com/discover)'s discover page, dumps to S3. | `job_1` |
| `giftful-wishlists.py` | Python | Daily | Collects every wish on the current and past public [Giftful](https://giftful.com) lists of a set of friends and family (name, price, store, link, whether it's claimed), dumps to S3. The usernames are a secret. | `job_1` |
| `ny-lottery-winning-numbers.py` | Python | Daily | Collects the latest draws, winning numbers, and NY prize/winner counts for each draw game from the [NY Lottery](https://nylottery.ny.gov/all-winning-numbers), dumps to S3. | `job_1` |
| `treasury-daily.py` | Python | Daily | Collects US Treasury yield curves, auction results and upcoming auctions, Debt to the Penny, and the daily cash balance from [home.treasury.gov](https://home.treasury.gov/resource-center/data-chart-center/interest-rates), [TreasuryDirect](https://www.treasurydirect.gov/), and [Fiscal Data](https://fiscaldata.treasury.gov/), dumps to S3. | `job_1` |
| `tmdb-now-playing.py` | Python | Daily | Collects the movies currently in US theaters from [TMDB](https://developer.themoviedb.org/reference/movie-now-playing-list)'s now playing endpoint, dumps to S3. | `job_1` |
| `lds-meetinghouses.py` | Python | Daily | Collects every [LDS meetinghouse](https://maps.churchofjesuschrist.org/) worldwide (~19,800) with address, coordinates and hours, plus the wards, stakes and other units that meet in each, dumps to S3. | `job_1` |
| `lds-temples.py` | Python | Daily | Collects every [LDS temple](https://www.churchofjesuschrist.org/temples/list) (~385) with its status (operating, renovation, opening soon, construction, announced), plus address, coordinates and hours from the Meetinghouse Locator, milestone dates (announced, groundbreaking, dedicated) from each details page, and upcoming closures, dumps to S3. | `job_1` |
| `faa-aircraft-registry.py` | Python | Daily | Saves the FAA's full [aircraft registry database](https://www.faa.gov/licenses_certificates/aircraft_certification/aircraft_registry/releasable_aircraft_download) zip (every US-registered aircraft, owner, and deregistration) whenever the FAA publishes a new release, dumps to S3. | `job_1` |
| `cnn-fear-greed.py` | Python | Daily | Snapshots the [CNN Fear & Greed Index](https://www.cnn.com/markets/fear-and-greed) from the JSON endpoint behind the page: the headline score and rating (with previous close, 1-week, 1-month and 1-year comparisons), its seven component indicators, and about a year of daily history for each, dumps to S3. | `job_1` |
| `lds-newsroom-rss.py` | Python | Daily | Collects the 25 latest press releases and announcements from the [Church Newsroom](https://newsroom.churchofjesuschrist.org/)'s official [RSS feed](https://newsroom.churchofjesuschrist.org/rss), with title, link, publish date, dateline, summary and image, dumps to S3. | `job_1` |
| `aaa-gas-prices.py` | Python | Daily | Collects [AAA](https://gasprices.aaa.com/)'s national, state (50 + DC), metro-area, and county gas price averages by grade (current, yesterday, week, month and year ago), plus record highs, dumps to S3 under `aaa-gas-prices/`. | `job_1` |
| `netflix-top-10.py` | Python | Daily | Saves Netflix's official [Top 10](https://www.netflix.com/tudum/top10) TSV downloads (formerly top10.netflix.com): global weekly top 10 films and TV with hours viewed and views, the weekly US top 10 films and TV (filtered from Netflix's all-countries file), and the all-time most popular list, all back to July 2021. Netflix publishes weekly on Tuesdays, so each file is converted to CSV and saved only when it changes, dumps to S3 under `netflix-top-10/`. | `job_1` |
| `billboard-hot-100.py` | Python | Daily | Parses the [Billboard Hot 100](https://www.billboard.com/charts/hot-100/) from its chart page: rank, title, artist, last week's rank, peak, weeks at No. 1, weeks on chart, and a new / re-entry flag for all 100 songs. Billboard publishes weekly on Tuesdays (dated the following Saturday), so each chart is saved once, as CSV, dumps to S3 under `billboard-hot-100/`. | `job_1` |
| `clair-job-postings.py` | Python | Daily | Collects every open job posting on [Clair](https://jobs.ashbyhq.com/clair)'s careers page from Ashby's public job posting API: title, department, team, location, workplace type, publish date, salary range and full description, dumps to S3. | `job_1` |
| `mormon-reddit-comments.py` | Python | Every 4 Hours | Grabs the latest 250 comments per ["mormon"](https://www.reddit.com/r/mormon/) subreddit, dumps to S3. | `job_2` |
| `zillow-scrape.py` | Python | Daily | Scrapes [Zillow](https://www.zillow.com/research/data/)'s basic, zipcode-level ZHVF file, dumps to S3. | `job_3` |
| `tsa-passenger-volumes.py` | Python | Daily | Scrapes daily passenger volume counts reported by the TSA, dumps to S3. | `job_3` |
| `mta-lift-status.py` | Python | Daily | Scrapes elevator and escalator status logs from NY's Metro North Railroad, dumps to S3 under `mta/metro-north-lifts/`. | `job_3` |
| `nyrr-races.py` | Python | Daily | Scrapes a list of upcoming races hosted by NYRR, dumps to S3. | `job_3` |
| `ksl-rentals.py` | Python | Daily | Scrapes [KSL's](https://homes.ksl.com/rent/search) rental unit listings in Utah County, dumps to S3. | `job_3` |
| `hacker-news.py` | Python | Daily | Scrapes the first ten pages of YC's [Hacker News](https://news.ycombinator.com/news?p=1), dumps to S3. | `job_3` |
| `travel-advisories.py` | Python | Daily | Collects the US State Department's [travel advisories](https://travel.state.gov/_res/rss/TAsTWs.xml) from its official RSS feed, dumps to S3. | `job_3` |
| `westchester-tax-parcels.py` | Python | Daily | Snapshots every tax parcel in New Rochelle and Scarsdale (~21,700) from Westchester County's [DataHub tax parcel layer](https://giswww.westchestergov.com/ArcGIS/rest/services/DataHub_TaxParcels/MapServer/0) (NYS's parcel file joined to the assessment roll): address, owner, mailing address, property class, assessed and full market value, year built, living area, bedrooms and baths, lot size and a centroid. Checked daily and saved only when it changes, since the layer is replaced in place about yearly, dumps to S3. | `job_3` |
| `pinal-county-parcels.py` | Python | Daily | Scrapes parcel details from the Pinal County, Arizona parcel search, dumps to S3. | `job_4` |
| `open-meteo-weather-hourly.py` | Python | Hourly | Collects current weather conditions for Scarsdale, NY from [Open-Meteo](https://open-meteo.com/), dumps to S3. | `job_5` |
| `citibike-station-status.py` | Python | Hourly | Snapshots bikes and docks available at every Citi Bike station from the public [GBFS feed](https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json), with station name, location, and capacity, dumps to S3. | `job_5` |
| `faa-airport-status.py` | Python | Hourly | Snapshots the FAA's live [airport status](https://nasstatus.faa.gov/) feed: ground stops, ground delay programs, arrival/departure delays, airspace flow programs, and closures, dumps to S3. | `job_5` |
| `metro-north-trip-updates.py` | Python | Hourly | Snapshots every Metro-North train in MTA's [GTFS-realtime feed](https://api.mta.info/#/subwayRealTimeFeeds) with its predicted arrival, track, and status at each upcoming stop, joined to the [static schedule](https://rrgtfsfeeds.s3.amazonaws.com/gtfsmnr.zip) for scheduled times and a computed delay, dumps to S3. | `job_5` |
| `metro-north-service-alerts.py` | Python | Hourly | Snapshots Metro-North's [GTFS-realtime service alerts](https://api.mta.info/#/serviceAlerts): live delay and cancellation notices for individual trains (with train number and cause), planned work, schedule changes, and station notices, dumps to S3. | `job_5` |
| `polymarket-markets.py` | Python | Hourly | Snapshots prices, bid/ask, volume and liquidity for the ~4,000 most active open markets on [Polymarket](https://polymarket.com/) (the top 2,000 each by 24-hour volume, total volume and liquidity) from its public [Gamma API](https://docs.polymarket.com/), dumps to S3. | `job_5` |
| `nyc-subway-train-positions.py` | Python | Hourly | Snapshots where every NYC subway train is from MTA's 8 [GTFS-realtime subway feeds](https://api.mta.info/#/subwayRealTimeFeeds): the station it's at or approaching and its status, the next stop with predicted arrival, the terminal, track, and an `in_service` flag that separates trains out on the line from scheduled trips that haven't started and finished ones, with station names and coordinates from the [static schedule](https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip), dumps to S3. | `job_5` |
| `coned-outages.py` | Python | Hourly | Snapshots Con Edison's [outage map](https://outagemap.coned.com/): customers out, customers served, outages and estimated restoration time for the whole system, each Westchester municipality (New Rochelle, Scarsdale, ...) and each NYC borough and neighborhood, dumps to S3. | `job_5` |
| `open-meteo-weather-daily.py` | Python | Daily | Backfills the previous day's 24 hourly weather readings for Scarsdale, NY from [Open-Meteo](https://open-meteo.com/), dumps to S3. | `job_6` |
| `ski-utah-snow-reports.py` | Python | Daily | Collects the morning snow report for every Utah resort on [Ski Utah](https://www.skiutah.com/snowreport), with the 11 Wasatch Range resorts flagged: overnight, 24-hour, 48-hour and 7-day snowfall, base depth, season total, runs, lifts and parks open, hours or opening date, and the resort's comments, plus each resort's daily base depth and season snowfall so far this season, dumps to S3. | `job_7` |
| `freshness-check.py` | Python | Daily | Checks every job's S3 output listed in jobs.yml: fails (so GitHub emails) when a job's newest file is older than its schedule allows, or much smaller than usual, and saves the report, dumps to S3. | `job_8` |
| `run-summary.py` | Python | Daily | Summarizes the last week of workflow runs from the records each run writes (data-pipeline-logs/runs/): per workflow and day, how many hours, 4-hour blocks or days got a run, how many completed, attempts, failures and how late scheduled runs started, dumps to S3. | `job_8` |

## Inactive

Not scheduled; kept in `archive/` for reference.

| Name | Type | Description |
| --- | --- | --- |
| `archive/last-fm-history.py` | Python | Collected recent listening history (the last 2,000 scrobbles) from the [Last.fm API](https://www.last.fm/api). Paused 2026-12-05: since 2026-12-01 the API answers its key with 403, and Last.fm now requires a Pro subscription to create and use API keys. |
| `archive/byu-calendar-events.py` | Python | Snapshotted the next 120 days of events on the [BYU calendar](https://calendar.byu.edu/) from its [Events API](https://calendar.byu.edu/events-api). Paused 2026-11-29 before its first scheduled run: calendar.byu.edu answers GitHub's runners with 403, whatever the User-Agent. Past events from 2017 were backfilled once by `tools/byu-calendar-backfill.py` into `byu/backfill/`. |
| `archive/spotify-playlist-history.py` | Python | Scrapes track list for Spotify's [Rap Cavier](https://open.spotify.com/playlist/37i9dQZF1DX0XUsuxWHRQd?si=8f0f87a0d4e04e0f) playlist, dumps to S3. |
| `archive/gila-buttes-parcels.r` | R | Scrapes details for ~280 parcels in the Gila Buttes subdivision in Casa Grande, Arizona, dumps to S3. |

<!-- END GENERATED FROM jobs.yml -->
