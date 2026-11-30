#include <Processors/Executors/Runtime/benchmarks/Shapes.h>
#include <Processors/Executors/Runtime/V1/PipelineExecutor.h>
#include <Functions/registerFunctions.h>
#include <Interpreters/Context.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>

#include <benchmark/benchmark.h>
#include <fmt/format.h>

#include <functional>
#include <memory>
#include <string>

#include <sys/resource.h>

using namespace DB;
using namespace DB::Runtime::Bench;

namespace
{

enum class Executor
{
    V1,
};

using Build = std::function<std::shared_ptr<Processors>(ContextPtr context, size_t threads)>;

struct Shape
{
    std::string name;
    Build build;
};

double contextSwitches()
{
    rusage current{};
    getrusage(RUSAGE_SELF, &current);
    return double(current.ru_nvcsw + current.ru_nivcsw);
}

ExecutorPtr makeExecutor(Executor executor, std::shared_ptr<Processors> processors)
{
    switch (executor)
    {
        case Executor::V1:
            return std::make_shared<Runtime::V1::PipelineExecutor>(std::move(processors), nullptr);
    }
}

ContextMutablePtr global_context;

void runShape(benchmark::State & state, Executor executor, const Build & build)
{
    const size_t threads = state.range(0);
    double switches = 0;

    for (auto _ : state)
    {
        state.PauseTiming();
        auto processors = build(global_context, threads);
        state.ResumeTiming();

        const double switches_before = contextSwitches();
        auto pipeline_executor = makeExecutor(executor, processors);
        pipeline_executor->execute(threads, false);
        switches += contextSwitches() - switches_before;
    }

    state.counters["switches"] = benchmark::Counter(switches, benchmark::Counter::kAvgIterations);
}

const VectorWithMemoryTracking<Shape> shapes
{
    {"Chain", [](ContextPtr context, size_t) { return chain(context, Load{}); }},
    {"FanOut", [](ContextPtr context, size_t threads) { return fanOut(context, threads, Load{.chunks = 40 * threads}); }},
    {"FanIn", [](ContextPtr context, size_t threads) { return fanIn(context, threads, Load{.chunks = 40 * threads}); }},
    {"Hub", [](ContextPtr context, size_t threads) { return hub(context, threads, Load{.chunks = 30}); }},
    {"ShortQuery", [](ContextPtr context, size_t) { return chain(context, Load{.chunks = 5}); }},
    {"FanInMerge", [](ContextPtr context, size_t threads) { return fanInMerge(context, 4 * threads, Load{.chunks = 40 * 4 * threads, .rows_per_chunk = 8192}); }},
    {"ManySources", [](ContextPtr context, size_t threads) { return manySources(context, 1000, threads, Load{.chunks = 1000, .rows_per_chunk = 8192}); }},
    {"WideFanIn", [](ContextPtr context, size_t) { return fanIn(context, 64, Load{.chunks = 40 * 64}); }},
    {"Delayed", [](ContextPtr context, size_t) { return delayed(context, Load{}); }},
    {"FanInAggregate", [](ContextPtr context, size_t threads) { return fanInAggregate(context, threads, Load{}); }},
    {"Aggregate", [](ContextPtr context, size_t threads) { return aggregate(context, threads, Load{.chunks = 40 * threads}); }},
    {"ManyPartsInOrder", [](ContextPtr context, size_t threads) { return manyPartsInOrder(context, 1000, threads, Load{.rows_per_chunk = 8192}); }},
};

const VectorWithMemoryTracking<std::pair<std::string, Executor>> executors
{
    {"v1", Executor::V1},
};

void registerAll()
{
    for (const auto & shape : shapes)
        for (const auto & [version, executor] : executors)
            benchmark::RegisterBenchmark(fmt::format("{}/{}", shape.name, version), runShape, executor, shape.build)
                ->ArgName("threads")
                ->Arg(1)
                ->Arg(4)
                ->Arg(16)
                ->UseRealTime()
                ->MeasureProcessCPUTime()
                ->Unit(benchmark::kMillisecond);
}

}

int main(int argc, char ** argv)
{
    SharedContextHolder shared_context = Context::createShared();
    global_context = Context::createGlobal(shared_context.get());
    global_context->makeGlobalContext();
    global_context->setPath("./");
    registerFunctions();
    GlobalThreadPool::initialize();

    registerAll();
    benchmark::Initialize(&argc, argv);
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();

    global_context->shutdown();
    global_context.reset();
    shared_context.reset();
    return 0;
}
