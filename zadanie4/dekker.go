package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync/atomic"
	"time"
)

// Takie same parametry jak w szablonie Ady.
const (
	nrOfProcesses = 2
	minSteps      = 50
	maxSteps      = 100
	minDelay      = 10 * time.Millisecond
	maxDelay      = 50 * time.Millisecond
	boardWidth    = nrOfProcesses
	boardHeight   = 4
)

// Process_State z Ady. iota nadaje kolejne wartosci od 0 do 3.
const (
	localSection = iota
	entryProtocol
	criticalSection
	exitProtocol
)

// Atomic_Components i Atomic z Ady. Poczatkowo false i 0.
var flag [nrOfProcesses]atomic.Bool
var turn atomic.Int32

// Odpowiedniki Position_Type i Trace_Type z Ady.
type position struct {
	x, y int
}

type trace struct {
	timeStamp time.Duration
	id        int
	position  position
	symbol    rune
}

// Odpowiednik Process_Type i lokalnych zmiennych taska.
type process struct {
	id        int
	symbol    rune
	position  position
	g         *rand.Rand
	nrOfSteps int
	traces    []trace
}

// Dane wysylane na koncu przez kazdy proces do Printera.
type report struct {
	traces []trace
}

// Odpowiednik Init z Ady. Kazdy proces ma swoj generator i historie.
func initProcess(id int, seed int64, startTime time.Time) *process {
	g := rand.New(rand.NewSource(seed))
	p := &process{
		id:        id,
		symbol:    rune('A' + id),
		position:  position{x: id, y: localSection},
		g:         g,
		nrOfSteps: minSteps + g.Intn(maxSteps-minSteps+1),
		traces:    make([]trace, 0, maxSteps+1),
	}
	p.storeTrace(startTime)
	return p
}

// Store_Trace - dopisujemy aktualna pozycje do historii procesu.
func (p *process) storeTrace(startTime time.Time) {
	p.traces = append(p.traces, trace{
		timeStamp: time.Since(startTime),
		id:        p.id,
		position:  p.position,
		symbol:    p.symbol,
	})
}

// Change_State - zmieniamy wiersz i zapisujemy zdarzenie.
func (p *process) changeState(state int, startTime time.Time) {
	p.position.y = state
	p.storeTrace(startTime)
}

// delay Min_Delay + (Max_Delay-Min_Delay)*Random(G) z Ady.
func (p *process) randomDelay() {
	time.Sleep(minDelay + time.Duration(p.g.Int63n(int64(maxDelay-minDelay))))
}

// Odpowiednik task body Process_Task_Type.
func (p *process) run(startTime time.Time, reports chan<- report) {
	i := p.id
	j := 1 - i // identyfikator drugiego procesu

	// W Adzie: for Step in 0 .. Nr_of_Steps/4 - 1 loop.
	for step := 0; step < p.nrOfSteps/4; step++ {
		// LOCAL_SECTION
		p.randomDelay()

		p.changeState(entryProtocol, startTime)

		// ENTRY_PROTOCOL - algorytm Dekkera.
		// Zglaszamy chec wejscia.
		flag[i].Store(true)

		for flag[j].Load() {
			if turn.Load() == int32(j) {
				// Ustepujemy drugiemu procesowi.
				flag[i].Store(false)

				// Czekamy na swoja kolej.
				for turn.Load() == int32(j) {
					runtime.Gosched()
				}

				// Ponownie zglaszamy chec wejscia.
				flag[i].Store(true)
			}
			// Nadal aktywnie sprawdzamy flage drugiego procesu.
			runtime.Gosched()
		}

		p.changeState(criticalSection, startTime)

		// CRITICAL_SECTION
		p.randomDelay()

		p.changeState(exitProtocol, startTime)

		// EXIT_PROTOCOL - zwalniamy dostep dopiero po sekcji krytycznej.
		turn.Store(int32(j)) // przekazujemy pierwszenstwo
		flag[i].Store(false)

		p.changeState(localSection, startTime)
	}

	// Odpowiednik Printer.Report z Ady. Kanal nie jest czescia algorytmu.
	reports <- report{traces: p.traces}
}

// Print_Traces - format musi pasowac do display-travel-2.bash.
func printTraces(traces []trace) {
	for _, t := range traces {
		fmt.Printf("%.9f %d %d %d %c\n", t.timeStamp.Seconds(),
			t.id, t.position.x, t.position.y, t.symbol)
	}
}

// Odpowiednik task Printer. Odbieramy po jednym raporcie od kazdego procesu.
func printer(reports <-chan report) {

	for i := 0; i < nrOfProcesses; i++ {
		r := <-reports
		printTraces(r.traces)

	}

	// Naglowek dla skryptu. Skrypt sam sortuje zdarzenia po czasie.
	fmt.Printf("-1 %d %d %d LOCAL_SECTION;ENTRY_PROTOCOL;CRITICAL_SECTION;EXIT_PROTOCOL;EXTRA_LABEL;\n",
		nrOfProcesses, boardWidth, boardHeight)
}

func main() {
	startTime := time.Now()
	reports := make(chan report, nrOfProcesses)
	var processes [nrOfProcesses]*process

	// Tak jak Init w Adzie, najpierw przygotowujemy wszystkie procesy.
	seed := time.Now().UnixNano()
	for i := range processes {
		processes[i] = initProcess(i, seed+int64(i), startTime)
	}

	// Odpowiednik Start - uruchamiamy wszystkie goroutines.
	for _, p := range processes {
		go p.run(startTime, reports)
	}

	// Main pelni role Printera i czeka na wszystkie raporty.
	printer(reports)
}
