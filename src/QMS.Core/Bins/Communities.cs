namespace QMS.Core.Bins;

/// <summary>
/// Louvain's communities of a weighted graph: nodes move to the neighbour community that gains most modularity until none
/// gains, then each community is a node and it starts again. A sequence by nature, so plain C#. The nodes go in the order
/// of their names, so that the same graph always gives the same communities.
/// </summary>
public static class Communities
{
    /// <returns>Each node's community, numbered from 0, the largest first.</returns>
    public static Dictionary<string, int> Of(IEnumerable<(string A, string B, double Weight)> edges)
    {
        List<(string A, string B, double Weight)> given = [.. edges.Where(e => e.A != e.B && e.Weight > 0)];
        string[] names = [.. given.SelectMany(e => new[] { e.A, e.B }).Distinct().Order(StringComparer.Ordinal)];
        Dictionary<string, int> index = names.Select((n, i) => (n, i)).ToDictionary(x => x.n, x => x.i);
        Dictionary<int, double>[] graph = Graph(names.Length, given.Select(e => (index[e.A], index[e.B], e.Weight)));
        int[] member = [.. Enumerable.Range(0, names.Length)];
        while (true)
        {
            int[] moved = Move(graph);
            int count = moved.Max(defaultValue: -1) + 1;
            member = [.. member.Select(m => moved[m])];
            if (count == graph.Length) break;
            // A community's inner weight is its node's loop, held once for each direction.
            graph = Graph(count, graph.SelectMany((next, a) => next.Where(n => n.Key >= a).Select(n => (moved[a], moved[n.Key], n.Key == a ? n.Value / 2 : n.Value))));
        }
        Dictionary<int, int> order = member.Select((c, i) => (c, i)).GroupBy(x => x.c).OrderByDescending(g => g.Count()).ThenBy(g => g.Min(x => x.i))
            .Select((g, rank) => (g.Key, rank)).ToDictionary(x => x.Key, x => x.rank);
        return names.Select((n, i) => (n, i)).ToDictionary(x => x.n, x => order[member[x.i]]);
    }

    private static int Max(this IEnumerable<int> values, int defaultValue) => values.DefaultIfEmpty(defaultValue).Max();

    /// <summary>Each node's neighbours and weights, both ways; a loop counts twice, as in a node's degree.</summary>
    private static Dictionary<int, double>[] Graph(int count, IEnumerable<(int A, int B, double Weight)> edges)
    {
        Dictionary<int, double>[] graph = [.. Enumerable.Range(0, count).Select(_ => new Dictionary<int, double>())];
        foreach (var (a, b, w) in edges)
        {
            graph[a][b] = graph[a].GetValueOrDefault(b) + w;
            graph[b][a] = graph[b].GetValueOrDefault(a) + w;
        }
        return graph;
    }

    /// <summary>The community each node ends in, numbered from 0 in the order first met.</summary>
    private static int[] Move(Dictionary<int, double>[] graph)
    {
        double[] degree = [.. graph.Select(n => n.Values.Sum())], total = [.. degree];
        double all = degree.Sum();
        int[] community = [.. Enumerable.Range(0, graph.Length)];
        for (bool again = true; again;)
        {
            again = false;
            for (int i = 0; i < graph.Length; i++)
            {
                Dictionary<int, double> to = [];
                foreach (var (j, w) in graph[i])
                    if (j != i) to[community[j]] = to.GetValueOrDefault(community[j]) + w;
                int from = community[i], best = from;
                total[from] -= degree[i];
                double gain = to.GetValueOrDefault(from) - total[from] * degree[i] / all;
                foreach (var (c, w) in to.OrderBy(x => x.Key))
                    if (w - total[c] * degree[i] / all is double g && g > gain + 1e-9) (best, gain) = (c, g);
                total[best] += degree[i];
                community[i] = best;
                again |= best != from;
            }
        }
        Dictionary<int, int> number = [];
        return [.. community.Select(c => number.TryGetValue(c, out int n) ? n : number[c] = number.Count)];
    }
}
