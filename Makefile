.PHONY: run test

run:
	python3 -m notification_service

test:
	python3 -m unittest discover -s tests -v

