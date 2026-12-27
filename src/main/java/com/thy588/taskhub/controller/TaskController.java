package com.thy588.taskhub.controller;

import com.thy588.taskhub.controller.dto.SubmitTaskRequest;
import com.thy588.taskhub.domain.Task;
import com.thy588.taskhub.service.TaskService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * 任务接口。
 *
 * <ul>
 *   <li>POST /tasks      提交任务（幂等，重复提交返回原任务）</li>
 *   <li>GET  /tasks/{id} 查询任务</li>
 * </ul>
 */
//注解不懂
@RestController
@RequestMapping("/tasks")
public class TaskController {

    private final TaskService taskService;

    public TaskController(TaskService taskService) {
        this.taskService = taskService;
    }

    @PostMapping
    public ResponseEntity<?> submit(@RequestBody SubmitTaskRequest request) {
        // 基本输入校验：三个字段都不能为空（更完整的校验框架后续再说）
        if (!StringUtils.hasText(request.idempotencyKey())
                || !StringUtils.hasText(request.taskType())
                || !StringUtils.hasText(request.payload())) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "idempotencyKey、taskType、payload 均不能为空"));
        }

        Task task = taskService.submit(request.idempotencyKey(), request.taskType(), request.payload());
        // 重复提交时也返回 201：调用方无法区分"新建"还是"已存在"，这正是幂等接口的语义
        return ResponseEntity.status(HttpStatus.CREATED).body(task);
    }

    @GetMapping("/{id}")
    public ResponseEntity<Task> getTask(@PathVariable Long id) {
        Task task = taskService.getTask(id);
        return task == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(task);
    }
}
