"""A directed GraphSAGE with edge features, and the head that scores each payment.

Accounts are nodes and payments are edges. Each layer gives an account two summaries of its neighbourhood: the mean
message from the accounts that paid it, and the mean message from the accounts it paid, where a message combines the
neighbour's state with the payment itself (amount, format, how long ago, cross-currency). Keeping the directions
apart matters for laundering: fan-in, fan-out and pass-through are about which way money moves. Mean, not sum,
keeps the 15 hub accounts, with tens of thousands of payments, from swamping everything (decision 15).

The head scores a payment from [sender's state, receiver's state, the payment's own inputs]. With use_graph=False the
states are left out, which gives the same network without the graph: the control that shows what the graph adds.
"""
from __future__ import annotations

import torch
from torch import nn


def scatter_mean(values: torch.Tensor, index: torch.Tensor, size: int) -> torch.Tensor:
    total = values.new_zeros(size, values.shape[1]).index_add_(0, index, values)
    count = values.new_zeros(size).index_add_(0, index, values.new_ones(len(index)))
    return total / count.clamp(min=1).unsqueeze(1)


def node_inputs(src: torch.Tensor, dst: torch.Tensor, log_usd: torch.Tensor, nodes: int) -> torch.Tensor:
    """What each account looks like in the history window alone: payments sent and received, and their totals."""
    ones = torch.ones_like(log_usd)
    def add(index, v):
        return log_usd.new_zeros(nodes).index_add_(0, index, v)
    usd = torch.expm1(log_usd * 10)
    return torch.stack([
        torch.log1p(add(src, ones)), torch.log1p(add(dst, ones)),
        torch.log1p(add(src, usd)) / 10, torch.log1p(add(dst, usd)) / 10], dim=1)


class DirectedSageLayer(nn.Module):
    def __init__(self, hidden: int, edge_dim: int):
        super().__init__()
        self.message_in = nn.Linear(hidden + edge_dim, hidden)    # from the payer, about money coming in
        self.message_out = nn.Linear(hidden + edge_dim, hidden)   # from the payee, about money going out
        self.update = nn.Linear(3 * hidden, hidden)
        self.norm = nn.LayerNorm(hidden)

    def forward(self, h: torch.Tensor, src: torch.Tensor, dst: torch.Tensor, edge_attr: torch.Tensor) -> torch.Tensor:
        incoming = torch.relu(self.message_in(torch.cat([h[src], edge_attr], dim=1)))
        outgoing = torch.relu(self.message_out(torch.cat([h[dst], edge_attr], dim=1)))
        m_in = scatter_mean(incoming, dst, h.shape[0])
        m_out = scatter_mean(outgoing, src, h.shape[0])
        return self.norm(h + torch.relu(self.update(torch.cat([h, m_in, m_out], dim=1))))


class PaymentScorer(nn.Module):
    NODE_DIM = 4

    def __init__(self, edge_dim: int, target_dim: int, hidden: int = 32, layers: int = 2, use_graph: bool = True):
        super().__init__()
        self.use_graph = use_graph
        self.embed = nn.Linear(self.NODE_DIM, hidden)
        self.layers = nn.ModuleList([DirectedSageLayer(hidden, edge_dim + 1) for _ in range(layers)])   # +1: age
        head_in = target_dim + (2 * hidden if use_graph else 0)
        self.head = nn.Sequential(nn.Linear(head_in, 2 * hidden), nn.ReLU(), nn.Dropout(0.1),
                                  nn.Linear(2 * hidden, hidden), nn.ReLU(), nn.Linear(hidden, 1))

    def account_states(self, nodes: int, src: torch.Tensor, dst: torch.Tensor, edge_attr: torch.Tensor,
                       age: torch.Tensor) -> torch.Tensor:
        h = self.embed(node_inputs(src, dst, edge_attr[:, 0], nodes))
        e = torch.cat([edge_attr, age.unsqueeze(1)], dim=1)
        for layer in self.layers:
            h = layer(h, src, dst, e)
        return h

    def forward(self, target_inputs: torch.Tensor, target_src: torch.Tensor | None = None,
                target_dst: torch.Tensor | None = None, states: torch.Tensor | None = None) -> torch.Tensor:
        if self.use_graph:
            target_inputs = torch.cat([states[target_src], states[target_dst], target_inputs], dim=1)
        return self.head(target_inputs).squeeze(1)
