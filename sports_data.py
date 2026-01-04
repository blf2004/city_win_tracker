"""
Sports Data Pipeline

Fetches and stores historical game data from sports-reference.com sites:
- NFL (pro-football-reference.com)
- MLB (baseball-reference.com)
- NBA (basketball-reference.com)
- NHL (hockey-reference.com)

Data is stored in a local SQLite database with incremental update support.

Usage:
    from sports_data import SportsData

    db = SportsData()

    # Initial fetch or update (run this to populate/refresh data)
    db.update_all()

    # Query games
    nfl_games = db.get_nfl_games(year=2023)
    mlb_games = db.get_mlb_games(year=2023, team='BOS')

Requires: pip install pandas lxml
"""

import sqlite3
import pandas as pd
import subprocess
import re
from datetime import datetime
from pathlib import Path
from typing import Optional
from io import StringIO
import time
from bs4 import BeautifulSoup


# Historical data availability (approximate start years)
NFL_START_YEAR = 1960
MLB_START_YEAR = 1960
NBA_START_YEAR = 1960
NHL_START_YEAR = 1960

# NBA Playoff start dates by season (year = ending year of season, e.g., 2024 = 2023-24 season)
# Format: (month, day) for when playoffs begin
NBA_PLAYOFF_STARTS = {
    # 2020s
    2025: (4, 19),   # April 19, 2025
    2024: (4, 20),   # April 20, 2024
    2023: (4, 15),   # April 15, 2023
    2022: (4, 16),   # April 16, 2022
    2021: (5, 22),   # May 22, 2021 (COVID delayed)
    2020: (8, 17),   # August 17, 2020 (COVID bubble)
    # 2010s
    2019: (4, 13), 2018: (4, 14), 2017: (4, 15), 2016: (4, 16),
    2015: (4, 18), 2014: (4, 19), 2013: (4, 20), 2012: (4, 28),
    2011: (4, 16), 2010: (4, 17),
    # 2000s
    2009: (4, 18), 2008: (4, 19), 2007: (4, 21), 2006: (4, 22),
    2005: (4, 23), 2004: (4, 17), 2003: (4, 19), 2002: (4, 20),
    2001: (4, 21), 2000: (4, 22),
    # 1990s
    1999: (5, 8),    # Lockout-shortened season
    1998: (4, 23), 1997: (4, 24), 1996: (4, 25), 1995: (4, 27),
    1994: (4, 28), 1993: (4, 29), 1992: (4, 23), 1991: (4, 25),
    1990: (4, 26),
    # 1980s
    1989: (4, 27), 1988: (4, 28), 1987: (4, 23), 1986: (4, 17),
    1985: (4, 18), 1984: (4, 17), 1983: (4, 19), 1982: (4, 20),
    1981: (4, 1), 1980: (4, 2),
    # 1970s
    1979: (4, 11), 1978: (4, 12), 1977: (4, 12), 1976: (4, 13),
    1975: (4, 8), 1974: (4, 2), 1973: (4, 3), 1972: (3, 28),
    1971: (3, 23), 1970: (3, 25),
    # 1960s
    1969: (3, 26), 1968: (3, 22), 1967: (3, 21), 1966: (3, 24),
    1965: (3, 24), 1964: (3, 22), 1963: (3, 19), 1962: (3, 18),
    1961: (3, 14), 1960: (3, 15),
}

# NHL Playoff start dates by season (year = ending year of season)
NHL_PLAYOFF_STARTS = {
    # 2020s
    2025: (4, 19),   # April 19, 2025
    2024: (4, 20),   # April 20, 2024
    2023: (4, 17),   # April 17, 2023
    2022: (5, 2),    # May 2, 2022
    2021: (5, 15),   # May 15, 2021 (COVID delayed)
    2020: (8, 1),    # August 1, 2020 (COVID bubble)
    # 2010s
    2019: (4, 10), 2018: (4, 11), 2017: (4, 12), 2016: (4, 13),
    2015: (4, 15), 2014: (4, 16), 2013: (4, 30),  # Lockout-shortened
    2012: (4, 11), 2011: (4, 13), 2010: (4, 14),
    # 2000s
    2009: (4, 15), 2008: (4, 9), 2007: (4, 11), 2006: (4, 21),
    2005: None,      # Season cancelled (lockout)
    2004: (4, 7), 2003: (4, 9), 2002: (4, 17), 2001: (4, 11),
    2000: (4, 12),
    # 1990s
    1999: (4, 21), 1998: (4, 22), 1997: (4, 16), 1996: (4, 16),
    1995: (5, 6),    # Lockout-shortened
    1994: (4, 18), 1993: (4, 18), 1992: (4, 18), 1991: (4, 3),
    1990: (4, 4),
    # 1980s
    1989: (4, 5), 1988: (4, 6), 1987: (4, 8), 1986: (4, 9),
    1985: (4, 10), 1984: (4, 4), 1983: (4, 5), 1982: (4, 7),
    1981: (4, 8), 1980: (4, 8),
    # 1970s
    1979: (4, 10), 1978: (4, 11), 1977: (4, 5), 1976: (4, 6),
    1975: (4, 8), 1974: (4, 9), 1973: (4, 4), 1972: (4, 5),
    1971: (4, 7), 1970: (4, 8),
    # 1960s
    1969: (4, 2), 1968: (4, 4), 1967: (4, 6), 1966: (4, 7),
    1965: (4, 1), 1964: (3, 26), 1963: (3, 26), 1962: (3, 27),
    1961: (3, 21), 1960: (3, 24),
}

# Approximate playoff round durations (days from playoff start)
# Used to estimate which round a game is in
PLAYOFF_ROUND_OFFSETS = {
    'nba': {
        'first_round': 0,
        'conf_semis': 14,
        'conf_finals': 28,
        'finals': 42,
    },
    'nhl': {
        'first_round': 0,
        'second_round': 14,
        'conf_finals': 28,
        'finals': 42,
    }
}


def get_nba_game_type(game_date_str: str, season_year: int) -> str:
    """Determine if an NBA game is regular season or playoffs, and which round."""
    try:
        game_date = pd.to_datetime(game_date_str)
        playoff_start = NBA_PLAYOFF_STARTS.get(season_year)

        if not playoff_start:
            return 'Regular Season'

        playoff_start_date = pd.Timestamp(year=season_year if playoff_start[0] <= 8 else season_year - 1,
                                          month=playoff_start[0], day=playoff_start[1])

        # Handle COVID bubble (August 2020) - adjust year
        if season_year == 2020 and playoff_start[0] == 8:
            playoff_start_date = pd.Timestamp(year=2020, month=8, day=17)

        if game_date < playoff_start_date:
            return 'Regular Season'

        # Calculate days since playoff start to estimate round
        days_since_start = (game_date - playoff_start_date).days

        if days_since_start >= 42:
            return 'NBA Finals'
        elif days_since_start >= 28:
            return 'Conference Finals'
        elif days_since_start >= 14:
            return 'Conference Semifinals'
        else:
            return 'First Round'
    except:
        return 'Regular Season'


def get_nhl_game_type(game_date_str: str, season_year: int) -> str:
    """Determine if an NHL game is regular season or playoffs, and which round."""
    try:
        game_date = pd.to_datetime(game_date_str)
        playoff_start = NHL_PLAYOFF_STARTS.get(season_year)

        if not playoff_start:
            return 'Regular Season'

        playoff_start_date = pd.Timestamp(year=season_year if playoff_start[0] <= 8 else season_year - 1,
                                          month=playoff_start[0], day=playoff_start[1])

        # Handle COVID bubble (August 2020)
        if season_year == 2020 and playoff_start[0] == 8:
            playoff_start_date = pd.Timestamp(year=2020, month=8, day=1)

        if game_date < playoff_start_date:
            return 'Regular Season'

        # Calculate days since playoff start to estimate round
        days_since_start = (game_date - playoff_start_date).days

        if days_since_start >= 42:
            return 'Stanley Cup Finals'
        elif days_since_start >= 28:
            return 'Conference Finals'
        elif days_since_start >= 14:
            return 'Second Round'
        else:
            return 'First Round'
    except:
        return 'Regular Season'


def fetch_url(url: str) -> str:
    """Fetch URL content using curl (bypasses Python SSL issues)."""
    result = subprocess.run(
        ['curl', '-s', '-H', 'User-Agent: Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36', url],
        capture_output=True,
        text=True,
        timeout=60
    )
    if result.returncode != 0:
        raise Exception(f"Failed to fetch {url}: {result.stderr}")
    return result.stdout


class SportsData:
    def __init__(self, db_path: str = "sports_data.db"):
        """
        Initialize the sports data pipeline.

        Args:
            db_path: Path to the SQLite database file
        """
        self.db_path = Path(db_path)
        self._init_database()

    def _get_connection(self) -> sqlite3.Connection:
        return sqlite3.connect(self.db_path)

    def _init_database(self):
        """Create database tables if they don't exist."""
        with self._get_connection() as conn:
            # NFL games table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS nfl_games (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    game_date TEXT,
                    week INTEGER,
                    year INTEGER,
                    winner TEXT,
                    winner_score INTEGER,
                    loser TEXT,
                    loser_score INTEGER,
                    game_type TEXT DEFAULT 'Regular Season',
                    UNIQUE(game_date, winner, loser)
                )
            """)

            # Add game_type column if it doesn't exist (for existing databases)
            try:
                conn.execute("ALTER TABLE nfl_games ADD COLUMN game_type TEXT DEFAULT 'Regular Season'")
            except:
                pass

            # MLB games table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS mlb_games (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    game_date TEXT,
                    year INTEGER,
                    away_team TEXT,
                    home_team TEXT,
                    away_score INTEGER,
                    home_score INTEGER,
                    winner TEXT,
                    game_type TEXT DEFAULT 'Regular Season',
                    UNIQUE(game_date, away_team, home_team)
                )
            """)

            try:
                conn.execute("ALTER TABLE mlb_games ADD COLUMN game_type TEXT DEFAULT 'Regular Season'")
            except:
                pass

            # NBA games table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS nba_games (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    game_date TEXT,
                    year INTEGER,
                    away_team TEXT,
                    home_team TEXT,
                    away_score INTEGER,
                    home_score INTEGER,
                    winner TEXT,
                    game_type TEXT DEFAULT 'Regular Season',
                    UNIQUE(game_date, away_team, home_team)
                )
            """)

            try:
                conn.execute("ALTER TABLE nba_games ADD COLUMN game_type TEXT DEFAULT 'Regular Season'")
            except:
                pass

            # NHL games table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS nhl_games (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    game_date TEXT,
                    year INTEGER,
                    away_team TEXT,
                    home_team TEXT,
                    away_score INTEGER,
                    home_score INTEGER,
                    winner TEXT,
                    game_type TEXT DEFAULT 'Regular Season',
                    UNIQUE(game_date, away_team, home_team)
                )
            """)

            try:
                conn.execute("ALTER TABLE nhl_games ADD COLUMN game_type TEXT DEFAULT 'Regular Season'")
            except:
                pass

            # Metadata table for tracking updates
            conn.execute("""
                CREATE TABLE IF NOT EXISTS update_metadata (
                    league TEXT PRIMARY KEY,
                    last_update_date TEXT,
                    last_update_timestamp TEXT,
                    earliest_year INTEGER,
                    latest_year INTEGER
                )
            """)

            conn.commit()

    def _get_last_update(self, league: str) -> Optional[dict]:
        """Get the last update info for a league."""
        with self._get_connection() as conn:
            cursor = conn.execute(
                "SELECT last_update_date, earliest_year, latest_year FROM update_metadata WHERE league = ?",
                (league,)
            )
            row = cursor.fetchone()
            if row:
                return {
                    'last_update_date': row[0],
                    'earliest_year': row[1],
                    'latest_year': row[2]
                }
        return None

    def _set_update_metadata(self, league: str, last_date: str, earliest_year: int, latest_year: int):
        """Update the metadata for a league."""
        with self._get_connection() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO update_metadata
                (league, last_update_date, last_update_timestamp, earliest_year, latest_year)
                VALUES (?, ?, ?, ?, ?)
            """, (league, last_date, datetime.now().isoformat(), earliest_year, latest_year))
            conn.commit()

    # ==================== NFL ====================

    def update_nfl(self, start_year: Optional[int] = None, end_year: Optional[int] = None):
        """Update NFL games data from pro-football-reference.com."""
        current_year = datetime.now().year
        last_update = self._get_last_update('nfl')

        if last_update and start_year is None:
            start_year = last_update['latest_year']
            print(f"NFL: Incremental update from {start_year}")
        else:
            start_year = start_year or NFL_START_YEAR
            print(f"NFL: Full fetch from {start_year}")

        end_year = end_year or current_year
        games_added = 0

        for year in range(start_year, end_year + 1):
            print(f"  Fetching NFL {year}...")
            try:
                url = f"https://www.pro-football-reference.com/years/{year}/games.htm"
                html = fetch_url(url)
                tables = pd.read_html(StringIO(html))

                if not tables:
                    continue

                df = tables[0]
                # Clean up the dataframe
                df = df[df['Week'].notna()]
                df = df[df['Week'] != 'Week']  # Remove header rows

                for _, row in df.iterrows():
                    try:
                        week = row['Week']
                        week_str = str(week)

                        # Determine game type
                        playoff_rounds = {
                            'Wild Card': 'Wild Card',
                            'WildCard': 'Wild Card',
                            'Division': 'Divisional',
                            'Div': 'Divisional',
                            'Conf. Champ.': 'Conference Championship',
                            'ConfChamp': 'Conference Championship',
                            'SuperBowl': 'Super Bowl',
                            'Super Bowl': 'Super Bowl',
                        }

                        if week_str.isdigit():
                            game_type = 'Regular Season'
                        elif week_str in playoff_rounds:
                            game_type = playoff_rounds[week_str]
                        else:
                            # Skip unknown week types
                            continue

                        game_date = str(row['Date'])
                        winner = str(row['Winner/tie'])
                        loser = str(row['Loser/tie'])
                        winner_score = int(row['PtsW']) if pd.notna(row['PtsW']) else None
                        loser_score = int(row['PtsL']) if pd.notna(row['PtsL']) else None

                        if winner_score is None:
                            continue

                        week_num = int(week) if week_str.isdigit() else 0

                        with self._get_connection() as conn:
                            conn.execute("""
                                INSERT OR REPLACE INTO nfl_games
                                (game_date, week, year, winner, winner_score, loser, loser_score, game_type)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                            """, (game_date, week_num, year, winner, winner_score, loser, loser_score, game_type))
                            conn.commit()
                        games_added += 1
                    except Exception as e:
                        continue

                time.sleep(3)  # Be nice to the server
            except Exception as e:
                print(f"    Error: {e}")
                continue

        self._set_update_metadata('nfl', datetime.now().strftime('%Y-%m-%d'),
                                   start_year if not last_update else last_update['earliest_year'],
                                   end_year)
        print(f"NFL: Added/updated {games_added} games")

    def get_nfl_games(self, year: Optional[int] = None, team: Optional[str] = None,
                      week: Optional[int] = None) -> pd.DataFrame:
        """Query NFL games from the local database."""
        query = "SELECT * FROM nfl_games WHERE 1=1"
        params = []

        if year:
            query += " AND year = ?"
            params.append(year)
        if team:
            query += " AND (winner LIKE ? OR loser LIKE ?)"
            params.extend([f"%{team}%", f"%{team}%"])
        if week:
            query += " AND week = ?"
            params.append(week)

        query += " ORDER BY game_date"

        with self._get_connection() as conn:
            return pd.read_sql_query(query, conn, params=params)

    # ==================== MLB ====================

    def update_mlb(self, start_year: Optional[int] = None, end_year: Optional[int] = None):
        """Update MLB games data from baseball-reference.com."""
        current_year = datetime.now().year
        last_update = self._get_last_update('mlb')

        if last_update and start_year is None:
            start_year = last_update['latest_year']
            print(f"MLB: Incremental update from {start_year}")
        else:
            start_year = start_year or MLB_START_YEAR
            print(f"MLB: Full fetch from {start_year}")

        end_year = end_year or current_year
        games_added = 0

        for year in range(start_year, end_year + 1):
            print(f"  Fetching MLB {year}...")
            try:
                url = f"https://www.baseball-reference.com/leagues/majors/{year}-schedule.shtml"
                html = fetch_url(url)
                soup = BeautifulSoup(html, 'html.parser')

                current_date = None
                current_game_type = 'Regular Season'

                # MLB playoff round detection patterns
                mlb_playoff_patterns = {
                    'wild card': 'Wild Card',
                    'division series': 'Division Series',
                    'divisional': 'Division Series',
                    'nlds': 'NLDS',
                    'alds': 'ALDS',
                    'championship series': 'Championship Series',
                    'nlcs': 'NLCS',
                    'alcs': 'ALCS',
                    'world series': 'World Series',
                    'postseason': 'Postseason',
                }

                for elem in soup.find_all(['h2', 'h3', 'p']):
                    elem_text = elem.get_text(strip=True).lower()

                    # Check for playoff section headers (h2 elements often mark sections)
                    if elem.name == 'h2':
                        for pattern, game_type in mlb_playoff_patterns.items():
                            if pattern in elem_text:
                                current_game_type = game_type
                                break
                        else:
                            if 'regular' in elem_text or 'schedule' in elem_text:
                                current_game_type = 'Regular Season'
                        continue

                    if elem.name == 'h3':
                        # Date header like "Thursday, March 30, 2023"
                        # Also check if this is a playoff header
                        for pattern, game_type in mlb_playoff_patterns.items():
                            if pattern in elem_text:
                                current_game_type = game_type
                                break
                        current_date = elem.get_text(strip=True)
                        continue

                    if elem.name == 'p' and 'game' in elem.get('class', []):
                        if not current_date:
                            continue

                        try:
                            text = elem.get_text()
                            # Parse: "Team1 (score) @ Team2 (score)"
                            # Winner has <strong> tags
                            links = elem.find_all('a')
                            if len(links) < 2:
                                continue

                            # Extract teams from links
                            away_link = links[0]
                            home_link = links[1]

                            away_team = away_link.get_text(strip=True)
                            home_team = home_link.get_text(strip=True)

                            # Extract scores from parentheses
                            scores = re.findall(r'\((\d+)\)', text)
                            if len(scores) < 2:
                                continue

                            away_score = int(scores[0])
                            home_score = int(scores[1])

                            # Determine winner (team in <strong> tag)
                            winner_elem = elem.find('strong')
                            if winner_elem:
                                winner = winner_elem.get_text(strip=True).replace(f'({away_score})', '').replace(f'({home_score})', '').strip()
                            else:
                                winner = home_team if home_score > away_score else away_team

                            with self._get_connection() as conn:
                                conn.execute("""
                                    INSERT OR REPLACE INTO mlb_games
                                    (game_date, year, away_team, home_team, away_score, home_score, winner, game_type)
                                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                                """, (current_date, year, away_team, home_team, away_score, home_score, winner, current_game_type))
                                conn.commit()
                            games_added += 1
                        except Exception:
                            continue

                time.sleep(3)
            except Exception as e:
                print(f"    Error: {e}")
                continue

        self._set_update_metadata('mlb', datetime.now().strftime('%Y-%m-%d'),
                                   start_year if not last_update else last_update['earliest_year'],
                                   end_year)
        print(f"MLB: Added/updated {games_added} games")

    def get_mlb_games(self, year: Optional[int] = None, team: Optional[str] = None,
                      start_date: Optional[str] = None, end_date: Optional[str] = None) -> pd.DataFrame:
        """Query MLB games from the local database."""
        query = "SELECT * FROM mlb_games WHERE 1=1"
        params = []

        if year:
            query += " AND year = ?"
            params.append(year)
        if team:
            query += " AND (home_team LIKE ? OR away_team LIKE ?)"
            params.extend([f"%{team}%", f"%{team}%"])
        if start_date:
            query += " AND game_date >= ?"
            params.append(start_date)
        if end_date:
            query += " AND game_date <= ?"
            params.append(end_date)

        query += " ORDER BY game_date"

        with self._get_connection() as conn:
            return pd.read_sql_query(query, conn, params=params)

    # ==================== NBA ====================

    def update_nba(self, start_year: Optional[int] = None, end_year: Optional[int] = None):
        """Update NBA games data from basketball-reference.com."""
        current_year = datetime.now().year
        last_update = self._get_last_update('nba')

        if last_update and start_year is None:
            start_year = last_update['latest_year']
            print(f"NBA: Incremental update from {start_year}")
        else:
            start_year = start_year or NBA_START_YEAR
            print(f"NBA: Full fetch from {start_year}")

        end_year = end_year or current_year
        games_added = 0

        for year in range(start_year, end_year + 1):
            print(f"  Fetching NBA {year}...")
            # NBA season spans two years, labeled by ending year
            # Include summer months for COVID bubble season (2020)
            months = ['october', 'november', 'december', 'january', 'february', 'march', 'april', 'may', 'june', 'july', 'august', 'september']

            # Fetch all games (regular season and playoffs are on monthly pages)
            for month in months:
                try:
                    url = f"https://www.basketball-reference.com/leagues/NBA_{year}_games-{month}.html"
                    html = fetch_url(url)

                    if 'No games' in html or len(html) < 1000:
                        continue

                    tables = pd.read_html(StringIO(html))
                    if not tables:
                        continue

                    df = tables[0]
                    for _, row in df.iterrows():
                        try:
                            game_date = str(row.get('Date', ''))
                            away_team = str(row.get('Visitor/Neutral', ''))
                            home_team = str(row.get('Home/Neutral', ''))
                            away_score = row.get('PTS', None)
                            home_score = row.get('PTS.1', None)

                            if pd.isna(away_score) or pd.isna(home_score):
                                continue

                            away_score = int(away_score)
                            home_score = int(home_score)
                            winner = home_team if home_score > away_score else away_team

                            # Detect playoff games using season-specific start dates
                            game_type = get_nba_game_type(game_date, year)

                            with self._get_connection() as conn:
                                conn.execute("""
                                    INSERT OR REPLACE INTO nba_games
                                    (game_date, year, away_team, home_team, away_score, home_score, winner, game_type)
                                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                                """, (game_date, year, away_team, home_team, away_score, home_score, winner, game_type))
                                conn.commit()
                            games_added += 1
                        except Exception:
                            continue

                    time.sleep(5)  # Longer delay to avoid rate limiting
                except Exception:
                    continue

        self._set_update_metadata('nba', datetime.now().strftime('%Y-%m-%d'),
                                   start_year if not last_update else last_update['earliest_year'],
                                   end_year)
        print(f"NBA: Added/updated {games_added} games")

    def get_nba_games(self, year: Optional[int] = None, team: Optional[str] = None,
                      start_date: Optional[str] = None, end_date: Optional[str] = None) -> pd.DataFrame:
        """Query NBA games from the local database."""
        query = "SELECT * FROM nba_games WHERE 1=1"
        params = []

        if year:
            query += " AND year = ?"
            params.append(year)
        if team:
            query += " AND (home_team LIKE ? OR away_team LIKE ?)"
            params.extend([f"%{team}%", f"%{team}%"])
        if start_date:
            query += " AND game_date >= ?"
            params.append(start_date)
        if end_date:
            query += " AND game_date <= ?"
            params.append(end_date)

        query += " ORDER BY game_date"

        with self._get_connection() as conn:
            return pd.read_sql_query(query, conn, params=params)

    # ==================== NHL ====================

    def update_nhl(self, start_year: Optional[int] = None, end_year: Optional[int] = None):
        """Update NHL games data from hockey-reference.com."""
        current_year = datetime.now().year
        last_update = self._get_last_update('nhl')

        if last_update and start_year is None:
            start_year = last_update['latest_year']
            print(f"NHL: Incremental update from {start_year}")
        else:
            start_year = start_year or NHL_START_YEAR
            print(f"NHL: Full fetch from {start_year}")

        end_year = end_year or current_year
        games_added = 0

        for year in range(start_year, end_year + 1):
            print(f"  Fetching NHL {year}...")

            # Fetch all games (regular season page includes all games)
            try:
                url = f"https://www.hockey-reference.com/leagues/NHL_{year}_games.html"
                html = fetch_url(url)
                tables = pd.read_html(StringIO(html))

                if tables:
                    df = tables[0]
                    for _, row in df.iterrows():
                        try:
                            game_date = str(row.get('Date', ''))
                            away_team = str(row.get('Visitor', ''))
                            home_team = str(row.get('Home', ''))
                            away_score = row.get('G', None)
                            home_score = row.get('G.1', None)

                            if pd.isna(away_score) or pd.isna(home_score):
                                continue

                            away_score = int(away_score)
                            home_score = int(home_score)
                            winner = home_team if home_score > away_score else away_team

                            # Detect playoff games using season-specific start dates
                            game_type = get_nhl_game_type(game_date, year)

                            with self._get_connection() as conn:
                                conn.execute("""
                                    INSERT OR REPLACE INTO nhl_games
                                    (game_date, year, away_team, home_team, away_score, home_score, winner, game_type)
                                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                                """, (game_date, year, away_team, home_team, away_score, home_score, winner, game_type))
                                conn.commit()
                            games_added += 1
                        except Exception:
                            continue

                time.sleep(3)
            except Exception as e:
                print(f"    Error: {e}")

        self._set_update_metadata('nhl', datetime.now().strftime('%Y-%m-%d'),
                                   start_year if not last_update else last_update['earliest_year'],
                                   end_year)
        print(f"NHL: Added/updated {games_added} games")

    def get_nhl_games(self, year: Optional[int] = None, team: Optional[str] = None,
                      start_date: Optional[str] = None, end_date: Optional[str] = None) -> pd.DataFrame:
        """Query NHL games from the local database."""
        query = "SELECT * FROM nhl_games WHERE 1=1"
        params = []

        if year:
            query += " AND year = ?"
            params.append(year)
        if team:
            query += " AND (home_team LIKE ? OR away_team LIKE ?)"
            params.extend([f"%{team}%", f"%{team}%"])
        if start_date:
            query += " AND game_date >= ?"
            params.append(start_date)
        if end_date:
            query += " AND game_date <= ?"
            params.append(end_date)

        query += " ORDER BY game_date"

        with self._get_connection() as conn:
            return pd.read_sql_query(query, conn, params=params)

    # ==================== Convenience Methods ====================

    def update_all(self):
        """Update all leagues (initial fetch or incremental update)."""
        print("=" * 50)
        print("Sports Data Update")
        print("=" * 50)

        self.update_nfl()
        self.update_mlb()
        self.update_nba()
        self.update_nhl()

        print("=" * 50)
        print("Update complete!")

    def get_update_status(self) -> pd.DataFrame:
        """Get the update status for all leagues."""
        with self._get_connection() as conn:
            return pd.read_sql_query("SELECT * FROM update_metadata", conn)

    def get_game_counts(self) -> dict:
        """Get the number of games stored for each league."""
        counts = {}
        with self._get_connection() as conn:
            for table in ['nfl_games', 'mlb_games', 'nba_games', 'nhl_games']:
                cursor = conn.execute(f"SELECT COUNT(*) FROM {table}")
                counts[table.replace('_games', '').upper()] = cursor.fetchone()[0]
        return counts

    # ==================== City Win Tracker ====================

    # Team to city/region mapping
    TEAM_TO_CITY = {
        # Boston / New England
        'New England Patriots': 'Boston',
        'Boston Red Sox': 'Boston',
        'Boston Celtics': 'Boston',
        'Boston Bruins': 'Boston',
        'New England Revolution': 'Boston',

        # New York (NYC teams)
        'New York Giants': 'New York',
        'New York Jets': 'New York',
        'New York Yankees': 'New York',
        'New York Mets': 'New York',
        'New York Knicks': 'New York',
        'Brooklyn Nets': 'New York',
        'New York Rangers': 'New York',
        'New York Islanders': 'New York',
        'New Jersey Devils': 'New York',

        # Los Angeles / Anaheim
        'Los Angeles Rams': 'Los Angeles',
        'Los Angeles Chargers': 'Los Angeles',
        'Los Angeles Dodgers': 'Los Angeles',
        'Los Angeles Angels': 'Los Angeles',
        'Los Angeles Lakers': 'Los Angeles',
        'Los Angeles Clippers': 'Los Angeles',
        'Los Angeles Kings': 'Los Angeles',
        'Anaheim Ducks': 'Los Angeles',

        # Bay Area (San Francisco / Oakland / San Jose)
        'San Francisco 49ers': 'Bay Area',
        'Oakland Raiders': 'Bay Area',
        'Las Vegas Raiders': 'Las Vegas',  # Moved in 2020
        'San Francisco Giants': 'Bay Area',
        'Oakland Athletics': 'Bay Area',
        'Golden State Warriors': 'Bay Area',
        'San Jose Sharks': 'Bay Area',

        # Chicago
        'Chicago Bears': 'Chicago',
        'Chicago Cubs': 'Chicago',
        'Chicago White Sox': 'Chicago',
        'Chicago Bulls': 'Chicago',
        'Chicago Blackhawks': 'Chicago',

        # Philadelphia
        'Philadelphia Eagles': 'Philadelphia',
        'Philadelphia Phillies': 'Philadelphia',
        'Philadelphia 76ers': 'Philadelphia',
        'Philadelphia Flyers': 'Philadelphia',

        # Dallas / Fort Worth
        'Dallas Cowboys': 'Dallas',
        'Texas Rangers': 'Dallas',
        'Dallas Mavericks': 'Dallas',
        'Dallas Stars': 'Dallas',

        # Houston
        'Houston Texans': 'Houston',
        'Houston Astros': 'Houston',
        'Houston Rockets': 'Houston',

        # Washington D.C.
        'Washington Commanders': 'Washington D.C.',
        'Washington Football Team': 'Washington D.C.',
        'Washington Redskins': 'Washington D.C.',
        'Washington Nationals': 'Washington D.C.',
        'Washington Wizards': 'Washington D.C.',
        'Washington Capitals': 'Washington D.C.',

        # Miami / South Florida
        'Miami Dolphins': 'Miami',
        'Miami Marlins': 'Miami',
        'Miami Heat': 'Miami',
        'Florida Panthers': 'Miami',

        # Denver
        'Denver Broncos': 'Denver',
        'Colorado Rockies': 'Denver',
        'Denver Nuggets': 'Denver',
        'Colorado Avalanche': 'Denver',

        # Phoenix / Arizona
        'Arizona Cardinals': 'Phoenix',
        'Arizona Diamondbacks': 'Phoenix',
        'Phoenix Suns': 'Phoenix',
        'Arizona Coyotes': 'Phoenix',
        'Utah Hockey Club': 'Phoenix',

        # Detroit
        'Detroit Lions': 'Detroit',
        'Detroit Tigers': 'Detroit',
        'Detroit Pistons': 'Detroit',
        'Detroit Red Wings': 'Detroit',

        # Minneapolis / Minnesota
        'Minnesota Vikings': 'Minneapolis',
        'Minnesota Twins': 'Minneapolis',
        'Minnesota Timberwolves': 'Minneapolis',
        'Minnesota Wild': 'Minneapolis',

        # Atlanta
        'Atlanta Falcons': 'Atlanta',
        'Atlanta Braves': 'Atlanta',
        'Atlanta Hawks': 'Atlanta',

        # Seattle
        'Seattle Seahawks': 'Seattle',
        'Seattle Mariners': 'Seattle',
        'Seattle Kraken': 'Seattle',

        # Cleveland
        'Cleveland Browns': 'Cleveland',
        'Cleveland Guardians': 'Cleveland',
        'Cleveland Indians': 'Cleveland',
        'Cleveland Cavaliers': 'Cleveland',

        # Tampa Bay
        'Tampa Bay Buccaneers': 'Tampa Bay',
        'Tampa Bay Rays': 'Tampa Bay',
        'Tampa Bay Lightning': 'Tampa Bay',

        # Pittsburgh
        'Pittsburgh Steelers': 'Pittsburgh',
        'Pittsburgh Pirates': 'Pittsburgh',
        'Pittsburgh Penguins': 'Pittsburgh',

        # Baltimore
        'Baltimore Ravens': 'Baltimore',
        'Baltimore Orioles': 'Baltimore',

        # Indianapolis
        'Indianapolis Colts': 'Indianapolis',
        'Indiana Pacers': 'Indianapolis',

        # Cincinnati
        'Cincinnati Bengals': 'Cincinnati',
        'Cincinnati Reds': 'Cincinnati',

        # Kansas City
        'Kansas City Chiefs': 'Kansas City',
        'Kansas City Royals': 'Kansas City',

        # Milwaukee
        'Milwaukee Brewers': 'Milwaukee',
        'Milwaukee Bucks': 'Milwaukee',

        # San Diego
        'San Diego Padres': 'San Diego',

        # Arizona (already covered above)

        # Green Bay
        'Green Bay Packers': 'Green Bay',

        # New Orleans
        'New Orleans Saints': 'New Orleans',
        'New Orleans Pelicans': 'New Orleans',

        # Nashville / Tennessee
        'Tennessee Titans': 'Nashville',
        'Nashville Predators': 'Nashville',

        # Charlotte
        'Carolina Panthers': 'Charlotte',
        'Charlotte Hornets': 'Charlotte',
        'Carolina Hurricanes': 'Raleigh',

        # Jacksonville
        'Jacksonville Jaguars': 'Jacksonville',

        # Buffalo
        'Buffalo Bills': 'Buffalo',
        'Buffalo Sabres': 'Buffalo',

        # Las Vegas
        'Las Vegas Raiders': 'Las Vegas',
        'Vegas Golden Knights': 'Las Vegas',

        # Salt Lake City / Utah
        'Utah Jazz': 'Salt Lake City',

        # Portland
        'Portland Trail Blazers': 'Portland',

        # Sacramento
        'Sacramento Kings': 'Sacramento',

        # San Antonio
        'San Antonio Spurs': 'San Antonio',

        # Oklahoma City
        'Oklahoma City Thunder': 'Oklahoma City',

        # Memphis
        'Memphis Grizzlies': 'Memphis',

        # Toronto
        'Toronto Raptors': 'Toronto',
        'Toronto Blue Jays': 'Toronto',
        'Toronto Maple Leafs': 'Toronto',

        # Canadian teams
        'Montreal Canadiens': 'Montreal',
        'Ottawa Senators': 'Ottawa',
        'Winnipeg Jets': 'Winnipeg',
        'Calgary Flames': 'Calgary',
        'Edmonton Oilers': 'Edmonton',
        'Vancouver Canucks': 'Vancouver',
    }

    def _get_city_for_team(self, team_name: str) -> Optional[str]:
        """Get the city/region for a team name."""
        # Direct lookup
        if team_name in self.TEAM_TO_CITY:
            return self.TEAM_TO_CITY[team_name]

        # Partial match for variations
        for team, city in self.TEAM_TO_CITY.items():
            if team in team_name or team_name in team:
                return city

        return None

    def _normalize_date(self, d):
        """Convert various date formats to YYYY-MM-DD."""
        try:
            for fmt in ['%Y-%m-%d', '%A, %B %d, %Y', '%a, %b %d, %Y']:
                try:
                    return pd.to_datetime(d, format=fmt).strftime('%Y-%m-%d')
                except:
                    continue
            return pd.to_datetime(d).strftime('%Y-%m-%d')
        except:
            return d

    def get_multi_win_dates(self, city: Optional[str] = None, min_wins: int = 2) -> pd.DataFrame:
        """
        Find dates where a city had multiple wins across all sports.

        Args:
            city: Filter by specific city (e.g., 'Boston', 'Los Angeles')
            min_wins: Minimum number of wins to include (default 2)

        Returns:
            DataFrame with columns: date, city, win_count, games, leagues
        """
        all_wins = []

        with self._get_connection() as conn:
            # NFL wins - format: "Winner defeated Loser, score-score [Playoff Round]*"
            nfl_df = pd.read_sql_query(
                "SELECT game_date, winner, loser, winner_score, loser_score, game_type FROM nfl_games",
                conn
            )
            for _, row in nfl_df.iterrows():
                team_city = self._get_city_for_team(row['winner'])
                if team_city:
                    game_type = row.get('game_type', 'Regular Season') or 'Regular Season'
                    playoff_marker = f" [{game_type}]*" if game_type != 'Regular Season' else ""
                    result = f"{row['winner']} def. {row['loser']}, {row['winner_score']}-{row['loser_score']}{playoff_marker}"
                    all_wins.append({
                        'date': row['game_date'],
                        'city': team_city,
                        'team': row['winner'],
                        'result': result,
                        'league': 'NFL',
                        'game_type': game_type
                    })

            # MLB wins
            mlb_df = pd.read_sql_query(
                "SELECT game_date, winner, away_team, home_team, away_score, home_score, game_type FROM mlb_games",
                conn
            )
            for _, row in mlb_df.iterrows():
                team_city = self._get_city_for_team(row['winner'])
                if team_city:
                    loser = row['home_team'] if row['winner'] == row['away_team'] else row['away_team']
                    winner_score = row['away_score'] if row['winner'] == row['away_team'] else row['home_score']
                    loser_score = row['home_score'] if row['winner'] == row['away_team'] else row['away_score']
                    game_type = row.get('game_type', 'Regular Season') or 'Regular Season'
                    playoff_marker = f" [{game_type}]*" if game_type != 'Regular Season' else ""
                    result = f"{row['winner']} def. {loser}, {winner_score}-{loser_score}{playoff_marker}"
                    all_wins.append({
                        'date': row['game_date'],
                        'city': team_city,
                        'team': row['winner'],
                        'result': result,
                        'league': 'MLB',
                        'game_type': game_type
                    })

            # NBA wins
            nba_df = pd.read_sql_query(
                "SELECT game_date, winner, away_team, home_team, away_score, home_score, game_type FROM nba_games",
                conn
            )
            for _, row in nba_df.iterrows():
                team_city = self._get_city_for_team(row['winner'])
                if team_city:
                    loser = row['home_team'] if row['winner'] == row['away_team'] else row['away_team']
                    winner_score = row['away_score'] if row['winner'] == row['away_team'] else row['home_score']
                    loser_score = row['home_score'] if row['winner'] == row['away_team'] else row['away_score']
                    game_type = row.get('game_type', 'Regular Season') or 'Regular Season'
                    playoff_marker = f" [{game_type}]*" if game_type != 'Regular Season' else ""
                    result = f"{row['winner']} def. {loser}, {winner_score}-{loser_score}{playoff_marker}"
                    all_wins.append({
                        'date': row['game_date'],
                        'city': team_city,
                        'team': row['winner'],
                        'result': result,
                        'league': 'NBA',
                        'game_type': game_type
                    })

            # NHL wins
            nhl_df = pd.read_sql_query(
                "SELECT game_date, winner, away_team, home_team, away_score, home_score, game_type FROM nhl_games",
                conn
            )
            for _, row in nhl_df.iterrows():
                team_city = self._get_city_for_team(row['winner'])
                if team_city:
                    loser = row['home_team'] if row['winner'] == row['away_team'] else row['away_team']
                    winner_score = row['away_score'] if row['winner'] == row['away_team'] else row['home_score']
                    loser_score = row['home_score'] if row['winner'] == row['away_team'] else row['away_score']
                    game_type = row.get('game_type', 'Regular Season') or 'Regular Season'
                    playoff_marker = f" [{game_type}]*" if game_type != 'Regular Season' else ""
                    result = f"{row['winner']} def. {loser}, {winner_score}-{loser_score}{playoff_marker}"
                    all_wins.append({
                        'date': row['game_date'],
                        'city': team_city,
                        'team': row['winner'],
                        'result': result,
                        'league': 'NHL',
                        'game_type': game_type
                    })

        if not all_wins:
            return pd.DataFrame(columns=['date', 'city', 'win_count', 'games', 'leagues'])

        wins_df = pd.DataFrame(all_wins)
        wins_df['normalized_date'] = wins_df['date'].apply(self._normalize_date)

        # Group by normalized date and city
        grouped = wins_df.groupby(['normalized_date', 'city']).agg({
            'result': lambda x: ' | '.join(x),
            'league': lambda x: ', '.join(sorted(set(x))),
            'date': 'count'
        }).rename(columns={'date': 'win_count'}).reset_index()

        grouped = grouped.rename(columns={
            'normalized_date': 'date',
            'result': 'games',
            'league': 'leagues'
        })

        # Filter by minimum wins
        grouped = grouped[grouped['win_count'] >= min_wins]

        # Filter by city if specified
        if city:
            grouped = grouped[grouped['city'].str.contains(city, case=False)]

        # Sort by win count descending, then date
        grouped = grouped.sort_values(['win_count', 'date'], ascending=[False, False])

        return grouped[['date', 'city', 'win_count', 'games', 'leagues']]

    def get_cities(self) -> list:
        """Get list of all cities/regions in the database."""
        cities = set()
        with self._get_connection() as conn:
            for table, col in [('nfl_games', 'winner'), ('mlb_games', 'winner'),
                               ('nba_games', 'winner'), ('nhl_games', 'winner')]:
                df = pd.read_sql_query(f"SELECT DISTINCT {col} FROM {table}", conn)
                for team in df[col]:
                    city = self._get_city_for_team(team)
                    if city:
                        cities.add(city)
        return sorted(cities)

    def export_html(self, output_path: str = "index.html", min_wins: int = 2):
        """
        Export multi-win dates to a static HTML file with sorting/filtering.

        Args:
            output_path: Path for the output HTML file
            min_wins: Minimum wins to include in the export
        """
        import json

        df = self.get_multi_win_dates(min_wins=min_wins)
        cities = self.get_cities()
        data = df.to_dict('records')

        html = '''<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>City Win Tracker</title>
    <style>
        * { box-sizing: border-box; }
        body {
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
            margin: 0;
            padding: 20px;
            background: #f5f5f5;
        }
        .container {
            max-width: 1400px;
            margin: 0 auto;
        }
        h1 {
            color: #333;
            margin-bottom: 10px;
        }
        .subtitle {
            color: #666;
            margin-bottom: 20px;
        }
        .filters {
            background: white;
            padding: 15px;
            border-radius: 8px;
            margin-bottom: 20px;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
            display: flex;
            gap: 15px;
            flex-wrap: wrap;
            align-items: center;
        }
        .filter-group {
            display: flex;
            align-items: center;
            gap: 8px;
        }
        label {
            font-weight: 500;
            color: #555;
        }
        select, input {
            padding: 8px 12px;
            border: 1px solid #ddd;
            border-radius: 4px;
            font-size: 14px;
        }
        select { min-width: 150px; }
        input[type="number"] { width: 80px; }
        .stats {
            color: #666;
            font-size: 14px;
            margin-left: auto;
        }
        table {
            width: 100%;
            border-collapse: collapse;
            background: white;
            border-radius: 8px;
            overflow: hidden;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }
        th, td {
            padding: 12px 15px;
            text-align: left;
            border-bottom: 1px solid #eee;
            vertical-align: top;
        }
        th {
            background: #2c3e50;
            color: white;
            cursor: pointer;
            user-select: none;
            position: sticky;
            top: 0;
        }
        th:hover { background: #34495e; }
        th.sorted-asc::after { content: " ▲"; }
        th.sorted-desc::after { content: " ▼"; }
        th.no-sort { cursor: default; }
        th.no-sort:hover { background: #2c3e50; }
        tr:hover { background: #f8f9fa; }
        .win-count {
            display: inline-block;
            background: #3498db;
            color: white;
            padding: 2px 10px;
            border-radius: 12px;
            font-weight: bold;
        }
        .win-count.high { background: #27ae60; }
        .win-count.very-high { background: #e74c3c; }
        .games-list {
            display: flex;
            flex-direction: column;
            gap: 6px;
        }
        .game-result {
            display: flex;
            align-items: center;
            gap: 8px;
            font-size: 13px;
            padding: 4px 8px;
            background: #f8f9fa;
            border-radius: 4px;
            border-left: 3px solid #ccc;
        }
        .game-result.NFL { border-left-color: #013369; }
        .game-result.MLB { border-left-color: #002D72; }
        .game-result.NBA { border-left-color: #C9082A; }
        .game-result.NHL { border-left-color: #000; }
        .game-league {
            font-size: 10px;
            padding: 2px 5px;
            border-radius: 3px;
            font-weight: 600;
            min-width: 32px;
            text-align: center;
        }
        .game-league.NFL { background: #013369; color: white; }
        .game-league.MLB { background: #002D72; color: white; }
        .game-league.NBA { background: #C9082A; color: white; }
        .game-league.NHL { background: #000; color: white; }
        .game-text {
            color: #333;
        }
        .game-score {
            font-weight: 600;
            color: #27ae60;
        }
        .playoff-badge {
            font-size: 10px;
            padding: 2px 6px;
            border-radius: 3px;
            background: linear-gradient(135deg, #f39c12, #e74c3c);
            color: white;
            font-weight: 600;
            margin-left: 4px;
            white-space: nowrap;
        }
        .playoff-badge::before {
            content: "★ ";
        }
        .leagues {
            display: flex;
            gap: 4px;
            flex-wrap: wrap;
        }
        .league-tag {
            font-size: 11px;
            padding: 2px 6px;
            border-radius: 3px;
            font-weight: 500;
        }
        .league-NFL { background: #013369; color: white; }
        .league-MLB { background: #002D72; color: white; }
        .league-NBA { background: #C9082A; color: white; }
        .league-NHL { background: #000; color: white; }
        .no-results {
            text-align: center;
            padding: 40px;
            color: #666;
        }
        @media (max-width: 768px) {
            .filters { flex-direction: column; align-items: stretch; }
            .stats { margin-left: 0; margin-top: 10px; }
            th, td { padding: 8px 10px; font-size: 12px; }
            .game-result { font-size: 11px; }
        }
    </style>
</head>
<body>
    <div class="container">
        <h1>City Win Tracker</h1>
        <p class="subtitle">Dates where a city had multiple sports wins (1960-present)</p>

        <div class="filters">
            <div class="filter-group">
                <label for="cityFilter">City:</label>
                <select id="cityFilter">
                    <option value="">All Cities</option>
                </select>
            </div>
            <div class="filter-group">
                <label for="minWins">Min Wins:</label>
                <input type="number" id="minWins" value="2" min="2" max="10">
            </div>
            <div class="filter-group">
                <label for="leagueFilter">League:</label>
                <select id="leagueFilter">
                    <option value="">All Leagues</option>
                    <option value="NFL">NFL</option>
                    <option value="MLB">MLB</option>
                    <option value="NBA">NBA</option>
                    <option value="NHL">NHL</option>
                </select>
            </div>
            <span class="stats" id="stats"></span>
        </div>

        <table id="dataTable">
            <thead>
                <tr>
                    <th data-sort="date">Date</th>
                    <th data-sort="city">City</th>
                    <th data-sort="win_count">Wins</th>
                    <th class="no-sort">Game Results</th>
                </tr>
            </thead>
            <tbody id="tableBody"></tbody>
        </table>
    </div>

    <script>
    const DATA = ''' + json.dumps(data) + ''';
    const CITIES = ''' + json.dumps(cities) + ''';

    let currentSort = { column: 'win_count', direction: 'desc' };
    let filteredData = [...DATA];

    const citySelect = document.getElementById('cityFilter');
    CITIES.forEach(city => {
        const opt = document.createElement('option');
        opt.value = city;
        opt.textContent = city;
        citySelect.appendChild(opt);
    });

    function formatDate(dateStr) {
        // Parse as local date to avoid timezone shift
        const parts = dateStr.split('-');
        const d = new Date(parts[0], parts[1] - 1, parts[2]);
        return d.toLocaleDateString('en-US', { weekday: 'short', year: 'numeric', month: 'short', day: 'numeric' });
    }

    function detectLeague(gameText) {
        // Detect league based on team names
        const nflTeams = ['Patriots', 'Chiefs', 'Bills', 'Dolphins', 'Jets', 'Ravens', 'Bengals', 'Browns', 'Steelers', 'Texans', 'Colts', 'Jaguars', 'Titans', 'Broncos', 'Chargers', 'Raiders', 'Cowboys', 'Giants', 'Eagles', 'Commanders', 'Redskins', 'Bears', 'Lions', 'Packers', 'Vikings', 'Falcons', 'Panthers', 'Saints', 'Buccaneers', '49ers', 'Cardinals', 'Rams', 'Seahawks'];
        const nbaTeams = ['Celtics', 'Nets', 'Knicks', '76ers', 'Raptors', 'Bulls', 'Cavaliers', 'Pistons', 'Pacers', 'Bucks', 'Hawks', 'Hornets', 'Heat', 'Magic', 'Wizards', 'Nuggets', 'Timberwolves', 'Thunder', 'Trail Blazers', 'Jazz', 'Warriors', 'Clippers', 'Lakers', 'Suns', 'Kings', 'Mavericks', 'Rockets', 'Grizzlies', 'Pelicans', 'Spurs'];
        const nhlTeams = ['Bruins', 'Sabres', 'Red Wings', 'Panthers', 'Canadiens', 'Senators', 'Lightning', 'Maple Leafs', 'Hurricanes', 'Blue Jackets', 'Devils', 'Islanders', 'Rangers', 'Flyers', 'Penguins', 'Capitals', 'Blackhawks', 'Avalanche', 'Stars', 'Wild', 'Predators', 'Blues', 'Jets', 'Ducks', 'Coyotes', 'Flames', 'Oilers', 'Kings', 'Sharks', 'Kraken', 'Golden Knights', 'Canucks'];

        for (const team of nflTeams) {
            if (gameText.includes(team)) return 'NFL';
        }
        for (const team of nbaTeams) {
            if (gameText.includes(team)) return 'NBA';
        }
        for (const team of nhlTeams) {
            if (gameText.includes(team)) return 'NHL';
        }
        return 'MLB';
    }

    function formatGames(gamesStr) {
        const games = gamesStr.split(' | ');
        return games.map(game => {
            const league = detectLeague(game);
            // Parse "Team def. Opponent, score-score [Playoff Round]*" or "Team def. Opponent, score-score"
            const match = game.match(/(.+) def\\. (.+), (\\d+)-(\\d+)(?: \\[(.+)\\]\\*)?/);
            if (match) {
                const [_, winner, loser, winScore, loseScore, playoffRound] = match;
                const playoffBadge = playoffRound ? `<span class="playoff-badge">${playoffRound}</span>` : '';
                return `<div class="game-result ${league}">
                    <span class="game-league ${league}">${league}</span>
                    <span class="game-text">${winner} def. ${loser}</span>
                    <span class="game-score">${winScore}-${loseScore}</span>
                    ${playoffBadge}
                </div>`;
            }
            return `<div class="game-result">${game}</div>`;
        }).join('');
    }

    function renderTable() {
        const tbody = document.getElementById('tableBody');

        if (filteredData.length === 0) {
            tbody.innerHTML = '<tr><td colspan="4" class="no-results">No results found</td></tr>';
            document.getElementById('stats').textContent = '0 results';
            return;
        }

        tbody.innerHTML = filteredData.map(row => {
            const winClass = row.win_count >= 5 ? 'very-high' : row.win_count >= 4 ? 'high' : '';
            return `
                <tr>
                    <td>${formatDate(row.date)}</td>
                    <td>${row.city}</td>
                    <td><span class="win-count ${winClass}">${row.win_count}</span></td>
                    <td class="games-list">${formatGames(row.games)}</td>
                </tr>
            `;
        }).join('');

        document.getElementById('stats').textContent = `${filteredData.length} results`;
    }

    function applyFilters() {
        const city = document.getElementById('cityFilter').value;
        const minWins = parseInt(document.getElementById('minWins').value) || 2;
        const league = document.getElementById('leagueFilter').value;

        filteredData = DATA.filter(row => {
            if (city && row.city !== city) return false;
            if (row.win_count < minWins) return false;
            if (league && !row.leagues.includes(league)) return false;
            return true;
        });

        applySort();
        renderTable();
    }

    function applySort() {
        const { column, direction } = currentSort;
        filteredData.sort((a, b) => {
            let valA = a[column];
            let valB = b[column];

            if (column === 'date') {
                valA = new Date(valA);
                valB = new Date(valB);
            }

            if (valA < valB) return direction === 'asc' ? -1 : 1;
            if (valA > valB) return direction === 'asc' ? 1 : -1;
            return 0;
        });
    }

    document.getElementById('cityFilter').addEventListener('change', applyFilters);
    document.getElementById('minWins').addEventListener('change', applyFilters);
    document.getElementById('leagueFilter').addEventListener('change', applyFilters);

    document.querySelectorAll('th[data-sort]').forEach(th => {
        th.addEventListener('click', () => {
            const column = th.dataset.sort;

            if (currentSort.column === column) {
                currentSort.direction = currentSort.direction === 'asc' ? 'desc' : 'asc';
            } else {
                currentSort.column = column;
                currentSort.direction = column === 'date' ? 'desc' : 'desc';
            }

            document.querySelectorAll('th').forEach(t => t.classList.remove('sorted-asc', 'sorted-desc'));
            th.classList.add(currentSort.direction === 'asc' ? 'sorted-asc' : 'sorted-desc');

            applySort();
            renderTable();
        });
    });

    applyFilters();
    document.querySelector('th[data-sort="win_count"]').classList.add('sorted-desc');
    </script>
</body>
</html>'''

        output_file = Path(output_path)
        with open(output_file, 'w') as f:
            f.write(html)

        print(f"Exported {len(data)} rows to {output_file.absolute()}")

    def update_and_export(self):
        """Update all leagues and regenerate the HTML export."""
        self.update_all()
        self.export_html()
        print("\nHTML export regenerated!")


if __name__ == "__main__":
    import sys

    db = SportsData()

    if len(sys.argv) > 1:
        cmd = sys.argv[1]
        if cmd == "update":
            db.update_all()
        elif cmd == "export":
            db.export_html()
        elif cmd == "update-and-export":
            db.update_and_export()
        elif cmd == "status":
            print("Game counts:", db.get_game_counts())
            print("\nUpdate status:")
            print(db.get_update_status())
        else:
            print(f"Unknown command: {cmd}")
            print("Usage: python sports_data.py [update|export|update-and-export|status]")
    else:
        print("Usage: python sports_data.py [update|export|update-and-export|status]")
        print("\nCurrent status:")
        print("Game counts:", db.get_game_counts())
