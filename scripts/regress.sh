#!/usr/bin/env bash
# Regression runs that fit what changed: one build, then one run of the tests chosen.
#
#   scripts/regress.sh [options] [group | test:<class>]...
#
# Without a group, the tests are chosen by the files that differ from origin/main: committed, staged, not staged and new.
#   --since <ref>   the files that differ from <ref> instead (after a push: the last commit before it)
#   --files <f>...  as if these files had changed (the last option: it takes the rest of the line)
#   --release       builds and tests in Release
#   --dry-run       prints what changed, the groups it asks for and the tests, and stops
#
# Groups (the tables are below):
#   names   the check that no private name would be published; part of every run
#   pages   the pages, what they offer to whom, and the letters (a minute)
#   desks   pages + the desks and stores behind them, the API, the settings, the planners' file (a minute)
#   slow    the tests that run the whole chain on the mock business, or the real warehouse's, for minutes each
#   full    everything: for a change of the engine, and for any file no rule knows (five and a half minutes)
#
# What a change asks for:
#   documents, the archive, scripts        names
#   components, style, scripts of pages    pages, and the slow tests that name the component or one that shows it
#   desks, stores, API, commands           desks, and the slow tests that name the file's type
#   a test file                            its own classes
#   the engine, the mock, projects, the tests' shared helpers, anything unknown      full
#
# A test class in no table runs with every group, until it is put in one.
# The full run wants the machine to itself: the trucks' solver has a limit of 30 s by the clock.
# A test that fails is run again alone: passing then, it is reported FLAKY (load), not failed.
# Logs go to $REGRESS_LOG_DIR (default: $TMPDIR/qms-regress). The exit code is 0 when all passed, 1 when the build or a
# test failed or no test ran, 2 for a wrong call, 3 when nothing changed. $REGRESS_TIMEOUT (default 20m) limits a run.
set -u

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 2
project=tests/QMS.Tests

# Group -> test classes. What is in neither pages, desks nor slow is the engine's, and runs in full only.
pages="ApprovalInbox BinMap DataSummary DemandAlerts FlightApprovals ForecastScore InputPage ItemDesk Layout LoadingPage ManualOrder
    MasterDesk Mock OrderApprovals Shipment OrderRecords OrdersPage ParameterDesk PlanReleases Rights RtfPage ExcessPage StockPage SignIn StockWeeks"
desks="Account ActsApi BacktestStudy Calibration Freight LoadingActuals Shipment BinSizes BuyerOrders Decisions InactiveItems InputReason LakeJobs LakeMigration PlanLake
    PlanParameters PlansApi PrepareOverride QmsConfig ScenarioApi Scenario Slotting"
engine="Backtest Consolidation DemandClassification DemandForecast DemandPattern DemandTypeTable Eta FclSimulation
    ForecastAdjustment ForecastBasis ForecastConsumption ForecastTrial LakeImport LakeStore LeadTime LotSizing MergedTable
    MlForecast MlSafety Mrp Netting NetworkSafety OpenWaits Pegging PlannedForecast Planning ReturnToForecast
    RouteSimulation Routes DemandPriority SafetyCalibration SafetyFloor SafetyStock SafetySuggestion ServiceMatrix SmartMrp StockHealth TableDelta TruckPlan WarehouseSource WeeklyDemand"
# The slow ones: the test class (or one test of it) -> the file it is in.
scenario_run=An_empty_scenario_plans_as_main_and_one_cell_moves_only_what_hangs_on_it
declare -A slow=([NewProduct]=NewProductTests [RunDesk]=RunDeskTests [BacktestDesk]=BacktestDeskTests
    [EarlierLake]=PlanParametersTests [LostImport]=PlanReleasesTests [scenario-run]=ScenarioTests)

# ---- what is asked for ----
configuration=Debug dry=0 since=origin/main files=() asked=()
usage() { sed -n '2,35p' "$0" | sed 's/^# \{0,1\}//'; }
while [ $# -gt 0 ]; do
    case "$1" in
        --release) configuration=Release ;;
        --dry-run) dry=1 ;;
        --since) [ $# -gt 1 ] || { echo "--since needs a commit" >&2; exit 2; }; since=$2; shift ;;
        --files) shift; [ $# -gt 0 ] || { echo "--files needs files" >&2; exit 2; }; files=("$@"); break ;;
        -h | --help) usage; exit 0 ;;
        names | pages | desks | slow | full | test:?*) asked+=("$1") ;;
        *) echo "unknown group or option: $1" >&2; usage >&2; exit 2 ;;
    esac
    shift
done

declare -A chosen=() # class, or scenario-run -> 1
full=0
choose() { local c; for c in "$@"; do chosen[$c]=1; done; }
group() {
    case "$1" in
        names) ;;
        pages) choose $pages ;;
        desks) choose $pages $desks ;;
        slow) choose "${!slow[@]}" ;;
        full) full=1 ;;
    esac
}

# The slow tests whose file names one of the words given.
slow_naming() {
    local s w
    for s in "${!slow[@]}"; do
        for w in "$@"; do grep -qw -- "$w" "$project/${slow[$s]}.cs" && { choose "$s"; why+=" +$s"; break; }; done
    done
}

# A component and all that show it, directly or through others.
shown_by() {
    local all=("$1") i=0 f n
    while [ $i -lt ${#all[@]} ]; do
        while IFS= read -r f; do
            n=$(basename "$f" .razor)
            [[ " ${all[*]} " == *" $n "* ]] || all+=("$n")
        done < <(grep -rlE --include='*.razor' "<${all[$i]}[ />]|<${all[$i]}$" src/QMS.Web/Components)
        i=$((i + 1))
    done
    echo "${all[@]}"
}

# The test classes a file declares, without their "Tests".
classes_in() { grep -ohE '^public (sealed |partial )*class \w+Tests\b' "$@" | sed -E 's/.* (\w+)Tests$/\1/' | sort -u; }

# file -> groups and tests; what was decided goes into $why.
judge() {
    local f=$1 name found
    name=$(basename "$f"); name=${name%.cs}; name=${name%.razor}
    case "$f" in
        *.csproj | *.props | *.targets | *.slnx | global.json | nuget.config) why=full; group full ;;
        docs/* | archive/* | scripts/* | README.md | LICENSE | .gitignore | .vscode/*) why=names ;;
        qms.sample.toml) why="its readers"; choose QmsConfig PlanParameters ;;

        tests/QMS.Tests/*.cs)
            if [ ! -f "$f" ]; then why="deleted"; return; fi
            found=$(classes_in "$f")
            if [ -z "$found" ]; then why="full (shared helper)"; group full; return; fi
            why="its classes: $(echo $found)"; choose $found
            [ "$name" = ScenarioTests ] && choose scenario-run ;;

        src/QMS.Web/Components/_Imports.razor | src/QMS.Web/Components/*/_Imports.razor) why=pages; group pages ;;
        src/QMS.Web/*.razor) why=pages; group pages; slow_naming $(shown_by "$name") ;;
        src/QMS.Web/wwwroot/*) why=pages; group pages ;;

        # The commands the mock environment is made by, and those that run one and publish it.
        src/QMS.Cli/Commands/ChainCommands.cs | src/QMS.Cli/Commands/MockCommands.cs | src/QMS.Cli/Commands/LakeCommands.cs)
            why=full; group full ;;
        src/QMS.Cli/Commands/ReleaseCommands.cs) why="desks +LostImport"; group desks; choose LostImport ;;
        src/QMS.Cli/Commands/*.cs) why=desks; group desks ;;

        # Under the desks' folders, what the chain reads and runs by.
        src/QMS.Core/Runs/Chain.cs | src/QMS.Core/Runs/ScenarioRuns.cs | src/QMS.Core/Runs/Stores.cs | src/QMS.Core/Runs/PlanParameters.cs | \
            src/QMS.Core/Runs/QmsConfig.cs | src/QMS.Core/Runs/RunSettings.cs | src/QMS.Core/Runs/PastInputs.cs | src/QMS.Core/Runs/WarehouseImport.cs | \
            src/QMS.Core/Scenarios/Overlay*.cs | src/QMS.Core/Scenarios/ProductionOverrides.cs | src/QMS.Core/Scenarios/ScenarioLake.cs | \
            src/QMS.Core/Decisions/InactiveItems.cs | src/QMS.Core/Decisions/LoadingAgreements.cs) why="full (engine)"; group full ;;
        src/QMS.Core/Runs/Backtest*.cs) why="desks +BacktestDesk"; group desks; choose BacktestDesk ;;
        src/QMS.Api/RunRoutes.cs) why="desks +RunDesk +BacktestDesk"; group desks; choose RunDesk BacktestDesk ;;
        src/QMS.Core/Accounts/*.cs | src/QMS.Core/Bins/*.cs | src/QMS.Core/Decisions/*.cs | src/QMS.Core/Runs/*.cs | src/QMS.Core/Scenarios/*.cs | \
            src/QMS.Core/Route/PriorityDesk.cs | src/QMS.Api/* | src/QMS.Web/*)
            why=desks; group desks; slow_naming "${name%%.*}" ;;

        src/QMS.Core/*) why="full (engine)"; group full ;;
        *) why="full (no rule)"; group full ;;
    esac
}

if [ ${#files[@]} -gt 0 ] && [ ${#asked[@]} -gt 0 ]; then echo "groups or --files, not both" >&2; exit 2; fi
if [ ${#asked[@]} -gt 0 ]; then
    for a in "${asked[@]}"; do
        if [[ "$a" == test:* ]]; then
            c=${a#test:}; c=${c%Tests}
            classes_in "$project"/*.cs | grep -qx -- "$c" || { echo "no test class ${c}Tests" >&2; exit 2; }
            choose "$c"
            [ "$c" = Scenario ] && choose scenario-run
        else group "$a"; fi
    done
    title="${asked[*]}"
else
    if [ ${#files[@]} -eq 0 ]; then
        git rev-parse -q --verify "$since^{commit}" >/dev/null || { echo "no commit $since" >&2; exit 2; }
        mapfile -d '' -t files < <({ git diff -z --name-only --no-renames "$since" --; git diff -z --name-only --no-renames --cached "$since" --; git ls-files -z --others --exclude-standard; } | sort -zu)
        title="changes since $since"
    else title="files given"; fi
    [ ${#files[@]} -gt 0 ] || { echo "Nothing changed since $since; no tests run. After a push: --since <commit>, or name a group."; exit 3; }
    for f in "${files[@]}"; do why=; judge "$f"; printf '  %-58s %s\n' "$f" "$why"; done
fi

# ---- the filter ----
mapfile -t all < <(classes_in "$project"/*.cs)
for c in "${all[@]}"; do
    [[ " $(echo $pages $desks $engine PrivateNames "${!slow[@]}") " == *" $c "* ]] || { echo "  ${c}Tests is in no group of scripts/regress.sh: run every time"; choose "$c"; }
done
choose PrivateNames
filter=
if [ $full -eq 0 ]; then
    for c in "${!chosen[@]}"; do
        if [ "$c" = scenario-run ]; then term="FullyQualifiedName~QMS.Tests.ScenarioTests.$scenario_run"
        elif [ "$c" = Scenario ]; then term="(FullyQualifiedName~QMS.Tests.ScenarioTests.&FullyQualifiedName!~$scenario_run)"
        else term="FullyQualifiedName~QMS.Tests.${c}Tests."; fi
        filter+="${filter:+|}$term"
    done
    echo "Tests: $(printf '%s\n' "${!chosen[@]}" | sort | paste -sd' ')"
else echo "Tests: all"; fi
[ $dry -eq 0 ] || exit 0

# ---- build, test ----
logs=${REGRESS_LOG_DIR:-${TMPDIR:-/tmp}/qms-regress}
mkdir -p "$logs"
rm -f "$logs"/build.log "$logs"/tests.log "$logs"/rerun.log "$logs"/tests.trx
start=$SECONDS
echo "== build ($configuration)"
if ! dotnet build "$project" -c "$configuration" -nodeReuse:false >"$logs/build.log" 2>&1; then
    grep -E "error|warn" "$logs/build.log" | sort -u | head -20
    echo "Build FAILED; no tests run. Log: $logs/build.log"
    exit 1
fi

# run LOG FILTER [argument...]: one run of the tests, its result line in $line, its numbers in $passed and $failed.
run() {
    local log=$1 tests=$2; shift 2
    timeout "${REGRESS_TIMEOUT:-20m}" dotnet test "$project" -c "$configuration" --no-build "$@" ${tests:+--filter "$tests"} >"$log" 2>&1
    rc=$?
    line=$(grep -E "^(Passed|Failed)!" "$log" | tail -1 | sed -E 's/ - [^ ]+\.dll.*//')
    passed=$(sed -nE 's/.*Passed: +([0-9]+).*/\1/p' <<<"$line"); failed=$(sed -nE 's/.*Failed: +([0-9]+).*/\1/p' <<<"$line")
    passed=${passed:-0} failed=${failed:-0}
}

echo "== test"
run "$logs/tests.log" "$filter" --logger "trx;LogFileName=tests.trx" --results-directory "$logs"
took=$((SECONDS - start))
state=ok
[ $rc -eq 0 ] && [ "$passed" -gt 0 ] || state=FAILED
[ -n "$line" ] || line="no result (exit $rc$([ $rc -eq 124 ] && echo ", past the time limit"))"
[ "$passed" -gt 0 ] || [ "$failed" -gt 0 ] || line+="; no test ran"
first=$line

mapfile -t names < <(grep -E "^\s+Failed [A-Za-z_]" "$logs/tests.log" | sed -E 's/^\s+Failed (.*) \[[^]]*\]\s*$/\1/; s/\(.*\)$//; s/ +$//' | sort -u)
# Again alone, where the run came to its end and few enough failed to be load.
if [ $state = FAILED ] && [ $rc -ne 124 ] && [ "$failed" -gt 0 ] && [ ${#names[@]} -gt 0 ] && [ ${#names[@]} -le 20 ]; then
    again=$(printf 'FullyQualifiedName=%s|' "${names[@]}")
    echo "== again, alone: ${#names[@]} failed"
    run "$logs/rerun.log" "${again%|}"
    # Only where each ran again and passed: a filter that matches nothing exits 0 too.
    [ $rc -eq 0 ] && [ "$failed" -eq 0 ] && [ "$passed" -ge ${#names[@]} ] && state=FLAKY
fi

echo
echo "Regression ($title, $configuration): $state, $took s. $first"
case $state in
    FLAKY) echo "Passed alone, failed under load:"; printf '    %s\n' "${names[@]}" ;;
    FAILED) [ ${#names[@]} -eq 0 ] || { echo "Failed:"; printf '    %s\n' "${names[@]}"; } ;;
esac
echo "Logs: $logs"
[ $state != FAILED ]
