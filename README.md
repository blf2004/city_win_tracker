# City Win Tracker

Track dates when a city had multiple professional sports wins across NFL, MLB, NBA, and NHL (1960-present).

## Features

- Fetches historical game data from sports-reference.com sites
- Stores data in SQLite for fast queries and incremental updates
- Season-specific playoff detection (including COVID bubble seasons)
- Groups teams by city/region (e.g., Bay Area, New England, Los Angeles)
- Exports to interactive HTML with filtering and sorting
- Playoff games marked with round indicators

## Installation

```bash
pip install pandas beautifulsoup4 html5lib
```

## Usage

### Fetch/Update Data

```bash
# Full update (fetches all leagues)
python sports_data.py update

# Check status
python sports_data.py status
```

### Export to HTML

```bash
python sports_data.py export
open index.html
```

### Python API

```python
from sports_data import SportsData

sd = SportsData()

# Get multi-win dates
df = sd.get_multi_win_dates(min_wins=3)

# Filter by city
boston_wins = sd.get_multi_win_dates(city="Boston", min_wins=2)

# Query specific games
nfl_games = sd.get_nfl_games(year=2024, team="Patriots")
```

## Data Coverage

| League | Years | Games |
|--------|-------|-------|
| NFL | 1960-2025 | ~15,000 |
| MLB | 1960-2025 | ~136,000 |
| NBA | 1960-2025 | ~67,000 |
| NHL | 1960-2025 | ~57,000 |

## City/Region Groupings

Teams are grouped by metropolitan area:
- **Boston**: Patriots, Red Sox, Celtics, Bruins
- **New York**: Giants, Jets, Yankees, Mets, Knicks, Nets, Rangers, Islanders, Devils
- **Bay Area**: 49ers, Raiders, Giants, Athletics, Warriors, Sharks
- **Los Angeles**: Rams, Chargers, Dodgers, Angels, Lakers, Clippers, Kings, Ducks

See `TEAM_TO_CITY` in `sports_data.py` for the full mapping.

## Playoff Detection

Games are tagged with playoff round:
- **NFL**: Wild Card, Divisional, Conference Championship, Super Bowl
- **MLB**: Postseason (Wild Card, Division Series, Championship Series, World Series)
- **NBA**: First Round, Conference Semifinals, Conference Finals, NBA Finals
- **NHL**: First Round, Second Round, Conference Finals, Stanley Cup Finals

Uses season-specific playoff start dates for accurate detection across all years, including:
- COVID bubble seasons (Aug-Oct 2020)
- Lockout-shortened seasons (1999 NBA, 1995/2005/2013 NHL)

## License

MIT
