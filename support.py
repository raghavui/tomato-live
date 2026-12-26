"""Small offline multinomial Naive Bayes intent model. Only tool names are predicted."""

import re
from collections import Counter
from math import log

TRAINING = {
    "explain_delay": "why is my order late delayed delay delays taking long slow overdue waiting "
    "stuck reason problem arrived yet missed time when how much longer",
    "get_order": "where is my order location status track tracking rider food delivery eta "
    "current position now show details update what happened delivered",
}


def words(text):
    return re.findall("[a-z]+", text.lower())


counts = {tool: Counter(words(text)) for tool, text in TRAINING.items()}
vocabulary = set().union(*counts.values())


def select_tools(question):
    features = [word for word in words(question) if word in vocabulary]

    def likelihood(tool):
        trained = counts[tool]
        size = sum(trained.values()) + len(vocabulary)
        return sum(log((1 + trained[word]) / size) for word in features)

    intent = max(counts, key=likelihood)
    return (
        ["get_order", "explain_delay"] if intent == "explain_delay" else ["get_order"]
    )
