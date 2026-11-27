"""Code lists from the TLC yellow taxi data dictionary, used to label Gold dimensions."""

RATECODES = {
    1: "Standard rate",
    2: "JFK",
    3: "Newark",
    4: "Nassau or Westchester",
    5: "Negotiated fare",
    6: "Group ride",
    99: "Unknown",
}

VENDORS = {
    1: "Creative Mobile Technologies",
    2: "Curb Mobility",
    6: "Myle Technologies",
    7: "Helix",
}

# Taxi zone id -> airport code
AIRPORTS = {132: "JFK", 138: "LGA", 1: "EWR"}

CARD_PAYMENT = 1
CASH_PAYMENT = 2
JFK_FLAT_RATECODE = 2
