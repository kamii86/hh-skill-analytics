"""Правила определения грейда и формата работы."""

import re
from time import sleep

NAME = "regex-v1"
DELAY_SECONDS = 1.0

GRADES = {
    "junior": r"(?<!\w)(?:junior|jr\.?|джун\w*|младш\w*)(?!\w)",
    "middle": r"(?<!\w)(?:middle|mid[ -]level|мидл\w*|миддл\w*)(?!\w)",
    "senior": r"(?<!\w)(?:senior|sr\.?|сеньор\w*|сениор\w*|старш\w*)(?!\w)",
    "lead": r"(?<!\w)(?:lead|tech[ -]?lead|team[ -]?lead|тимлид\w*|техлид\w*|ведущ\w*)(?!\w)",
}
FORMATS = {
    "гибрид": r"\b(?:гибрид\w*|hybrid)\b",
    "удалённо": r"\b(?:удален\w*|удаленк\w*|дистанцион\w*|remote)\b",
    "офис": r"\b(?:офис\w*|on[ -]site)\b",
}
NEGATION = re.compile(r"(?:\bне\s+(?:предусмотр\w+\s+|рассматрива\w+\s+)?|\bбез\s+|\bno\s+)$")


def normalize(text):
    return re.sub(r"\s+", " ", text.casefold().replace("ё", "е"))


def matches(pattern, text):
    return any(not NEGATION.search(text[max(0, match.start() - 40):match.start()])
               and not re.match(r"\s+(?:работ\w+\s+)?(?:не\s+(?:предусмотр|подход|возмож)|исключен)", text[match.end():])
               for match in re.finditer(pattern, text))


def classify(name, description):
    title = normalize(name)
    body = normalize(description)
    grade = "unknown"
    for text in (title, body):
        candidates = [label for label, pattern in GRADES.items() if matches(pattern, text)]
        if candidates:
            if len(candidates) == 1:
                grade = candidates[0]
            break

    work_format = next((label for label, pattern in FORMATS.items() if matches(pattern, f"{title} {body}")),
                       "не указано")
    return grade, work_format


def infer(name, description):
    sleep(DELAY_SECONDS)
    return classify(name, description)
