import { beforeEach, describe, expect, it, vi } from "vitest";
import { chatWithAgent, confirmAgentAction } from "@/api/supportAgent";

const { post } = vi.hoisted(() => ({ post: vi.fn() }));

vi.mock("@/utils/request", () => ({ default: { post } }));

describe("AI 客服接口响应", () => {
  const response = {
    answer: "已收到",
    handoffToHuman: false,
    toolUsed: null,
    conversationId: "conversation-1",
    pendingAction: null,
  };

  beforeEach(() => {
    post.mockReset().mockResolvedValue({ data: response });
  });

  it("直接读取聊天响应内容", async () => {
    const request = { question: "你好" };

    await expect(chatWithAgent(request)).resolves.toEqual(response);
    expect(post).toHaveBeenCalledWith("/api/support/agent/chat", request);
  });

  it("直接读取确认操作的响应内容", async () => {
    const pending = {
      action: "cancel_order_with_reason",
      orderId: 1,
      reason: "行程有变",
      summary: "取消订单",
    };

    await expect(confirmAgentAction(pending)).resolves.toEqual(response);
    expect(post).toHaveBeenCalledWith("/api/support/agent/confirm", pending);
  });
});
