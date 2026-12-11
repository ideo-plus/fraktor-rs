"""Build the Address contract and negative traces with Quint."""

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "actor_address",
    runs=("constructionsTest", "comparisonsTest", "authorityTest"),
    fields=("observed",),
    mutants=(
        Mutant(
            "port_without_user",
            ((
                "    if (a.userInfo.length() != a.port.length()) List()",
                "    if (a.userInfo.length() == 0 and a.port.length() == 1) List(local(a.scheme, a.host))\n"
                "    else if (a.userInfo.length() != a.port.length()) List()",
            ),),
            runs=("portWithoutUserTest",),
            violates=("parseMatches", "parseAddress"),
        ),
        Mutant(
            "utf8_order",
            (('"𐀀" -> 9, "" -> 10', '"𐀀" -> 10, "" -> 9'),),
            runs=("utf16BeforeBmpTest",),
            violates=("orderingMatches", "compareAddresses"),
        ),
    ),
)
