# FreshTrack – Setup checklist (Windows)

Tick each box when it works.

## 1. On every laptop
- [ ] **Python 3.12** – python.org installer, tick "Add python.exe to PATH".
      Check: `python --version`
- [ ] **Git** – git-scm.com. Check: `git --version`
- [ ] **VS Code** with the Python extension.
- Java / local PySpark is **not** needed: all Spark code runs on Databricks.

## 2. On the laptop that runs Airflow (one person)
- [ ] **Docker Desktop** with the **WSL 2** backend (Docker asks to enable it on first start).
      Check: `docker run hello-world`
- [ ] At least 8 GB RAM free for Docker (Settings → Resources).

## 3. Accounts (one person each)
- [ ] **GitHub** – one person creates an empty private repo `freshtrack` and invites the group.
- [ ] **Databricks Free Edition** – sign up at databricks.com (free edition, not the trial).
      Later we create a personal access token for Airflow (Settings → Developer → Access tokens).
- [ ] **Gmail for alerts** – a team Gmail account with **2-Step Verification** on, then create an
      **app password** (Google Account → Security → App passwords). Keep it private: it goes only in `.env`.

## 4. On the laptop that builds the dashboard
- [ ] **Power BI Desktop** (Windows only) from the Microsoft Store.

## 5. Get the code running
Command Prompt (cmd):
```bat
cd /d C:\freshtrack
python -m venv .venv
.venv\Scripts\activate
python -m pip install --upgrade pip
pip install -r requirements.txt
copy .env.example .env
pytest
```

Never commit `.env`, tokens or passwords. `.gitignore` already excludes them.
