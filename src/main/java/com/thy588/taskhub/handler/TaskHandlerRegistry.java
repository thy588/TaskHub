package com.thy588.taskhub.handler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 处理器注册表（第 2 周模块 3a）。
 *
 * <p>Spring 自动注入所有 TaskHandler 实现，按 getType() 建立路由表。
 * 新增任务类型 = 新增一个 @Component 处理器实现，无需修改 Worker 代码
 * （第 5 周 Starter 会把它抽象成可扩展的注册机制）。
 */
//将worker与实际的不同处理业务解耦，将不同任务对应的处理器统一注册到注册表，方便worker按照任务类型查找对应处理器
@Component
public class TaskHandlerRegistry {

    private static final Logger log = LoggerFactory.getLogger(TaskHandlerRegistry.class);

    private final Map<String, TaskHandler> handlerMap;

    public TaskHandlerRegistry(List<TaskHandler> handlers) {
        this.handlerMap = handlers.stream()
                .collect(Collectors.toMap(TaskHandler::getType, Function.identity()));
        log.info("[HandlerRegistry] 已注册任务处理器: {}", handlerMap.keySet());
    }

    /**
     * 按任务类型查找处理器。
     *
     * @return 处理器；未注册的类型返回 null（Worker 循环决定降级策略）
     */
    public TaskHandler getHandler(String taskType) {
        return handlerMap.get(taskType);
    }
}
