.PHONY: up down logs test drills drill-lab lab-up lab-down backup restore

up:            ## docker compose deployment
	docker compose up -d --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

test:          ## full pytest suite (needs pgserver + pytest from requirements-dev.txt)
	python3 -m pytest

drills:        ## failure drills against compose (wipe data first; restore/interrupt skipped)
	python3 drills/run_drills.py --reset

drill-lab:     ## full drills incl. old-DB restore and process interruption, no Docker
	python3 drills/labctl.py up
	python3 drills/run_drills.py --lab --reset

lab-up:        ## no-Docker local lab (two user-space PostgreSQL clusters)
	python3 drills/labctl.py up

lab-down:
	python3 drills/labctl.py down

backup:        ## snapshot old DB + evidence journal together (lab): make backup NAME=...
	python3 drills/labctl.py backup-all old $(NAME)

restore:       ## restore ONLY the old DB to that backup; the evidence journal stays
	python3 drills/labctl.py restore old $(NAME)
