//===----------------------------------------------------------------------===//
//
//                          BusTub
//
// buffer_pool_manager_instance.cpp
//
// Identification: src/buffer/buffer_pool_manager.cpp
//
// Copyright (c) 2015-2021, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "buffer/buffer_pool_manager_instance.h"

#include "common/exception.h"
#include "common/macros.h"

namespace bustub {

BufferPoolManagerInstance::BufferPoolManagerInstance(size_t pool_size, DiskManager *disk_manager, size_t replacer_k,
                                                     LogManager *log_manager)
    : pool_size_(pool_size), disk_manager_(disk_manager), log_manager_(log_manager) {
  // 为缓冲池分配连续的内存空间
  pages_ = new Page[pool_size_];
  page_table_ = new ExtendibleHashTable<page_id_t, frame_id_t>(bucket_size_);
  replacer_ = new LRUKReplacer(pool_size, replacer_k);

  // 初始时，所有页面都在空闲列表中
  for (size_t i = 0; i < pool_size_; ++i) {
    free_list_.emplace_back(static_cast<int>(i));
  }
}

BufferPoolManagerInstance::~BufferPoolManagerInstance() {
  delete[] pages_;
  delete page_table_;
  delete replacer_;
}

auto BufferPoolManagerInstance::NewPgImp(page_id_t *page_id) -> Page * {
  std::scoped_lock<std::mutex> lock(latch_);

  frame_id_t frame_id;
  bool found_frame = false;

  // 首先尝试从空闲列表获取帧
  if (!free_list_.empty()) {
    frame_id = free_list_.front();
    free_list_.pop_front();
    found_frame = true;
  } else {
    // 如果没有空闲帧，尝试使用替换器驱逐一个帧
    if (replacer_->Evict(&frame_id)) {
      found_frame = true;
      page_id_t old_page_id = pages_[frame_id].GetPageId();

      // 如果是脏页，需要写回磁盘
      if (pages_[frame_id].IsDirty()) {
        disk_manager_->WritePage(old_page_id, pages_[frame_id].GetData());
        pages_[frame_id].is_dirty_ = false;
      }
      // 从页表中移除旧映射
      page_table_->Remove(old_page_id);
    }
  }

  // 如果没有可用的帧，返回空指针
  if (!found_frame) {
    return nullptr;
  }

  // 分配新的页面ID并设置页面
  *page_id = AllocatePage();

  // 更新元数据和页面对象
  page_table_->Insert(*page_id, frame_id);
  replacer_->RecordAccess(frame_id);
  replacer_->SetEvictable(frame_id, false);  // 新页面默认不可驱逐

  pages_[frame_id].ResetMemory();
  pages_[frame_id].page_id_ = *page_id;
  pages_[frame_id].pin_count_ = 1;
  pages_[frame_id].is_dirty_ = false;

  return &pages_[frame_id];
}

auto BufferPoolManagerInstance::FetchPgImp(page_id_t page_id) -> Page * {
  std::scoped_lock<std::mutex> lock(latch_);

  frame_id_t frame_id;

  // 检查页面是否已经在缓冲池中
  if (page_table_->Find(page_id, frame_id)) {
    // 更新现有页面的元数据
    pages_[frame_id].pin_count_++;
    replacer_->RecordAccess(frame_id);
    replacer_->SetEvictable(frame_id, false);
    return &pages_[frame_id];
  }

  // 页面不在缓冲池中，需要从磁盘加载
  bool found_frame = false;
  
  // 首先尝试空闲列表
  if (!free_list_.empty()) {
    frame_id = free_list_.front();
    free_list_.pop_front();
    found_frame = true;
  } else {
    // 如果没有空闲帧，驱逐一个页面
    if (replacer_->Evict(&frame_id)) {
      found_frame = true;
      page_id_t old_page_id = pages_[frame_id].GetPageId();

      // 处理脏页
      if (pages_[frame_id].IsDirty()) {
        disk_manager_->WritePage(old_page_id, pages_[frame_id].GetData());
        pages_[frame_id].is_dirty_ = false;
      }
      
      page_table_->Remove(old_page_id);
    }
  }

  if (!found_frame) {
    return nullptr;
  }

  // 从磁盘加载页面数据
  disk_manager_->ReadPage(page_id, pages_[frame_id].GetData());

  // 更新元数据
  page_table_->Insert(page_id, frame_id);
  replacer_->RecordAccess(frame_id);
  replacer_->SetEvictable(frame_id, false);

  pages_[frame_id].page_id_ = page_id;
  pages_[frame_id].pin_count_ = 1;
  pages_[frame_id].is_dirty_ = false;

  return &pages_[frame_id];
}

auto BufferPoolManagerInstance::UnpinPgImp(page_id_t page_id, bool is_dirty) -> bool {
  std::scoped_lock<std::mutex> lock(latch_);

  frame_id_t frame_id;
  if (!page_table_->Find(page_id, frame_id)) {
    return false;
  }

  // 验证pin计数
  if (pages_[frame_id].GetPinCount() == 0) {
    return false;
  }

  // 减少pin计数
  pages_[frame_id].pin_count_--;

  // 更新脏标志（只能标记为脏，不能清理）
  if (is_dirty) {
    pages_[frame_id].is_dirty_ = true;
  }

  // 如果没有更多的pin，标记为可驱逐
  if (pages_[frame_id].GetPinCount() == 0) {
    replacer_->SetEvictable(frame_id, true);
  }

  return true;
}

auto BufferPoolManagerInstance::FlushPgImp(page_id_t page_id) -> bool {
  std::scoped_lock<std::mutex> lock(latch_);

  frame_id_t frame_id;
  if (!page_table_->Find(page_id, frame_id)) {
    return false;
  }

  // 将页面写入磁盘并清除脏标志
  disk_manager_->WritePage(page_id, pages_[frame_id].GetData());
  pages_[frame_id].is_dirty_ = false;

  return true;
}

void BufferPoolManagerInstance::FlushAllPgsImp() {
  std::scoped_lock<std::mutex> lock(latch_);

  // 刷新缓冲池中所有有效页面
  for (size_t i = 0; i < pool_size_; ++i) {
    page_id_t page_id = pages_[i].GetPageId();
    if (page_id != INVALID_PAGE_ID) {
      disk_manager_->WritePage(page_id, pages_[i].GetData());
      pages_[i].is_dirty_ = false;
    }
  }
}

auto BufferPoolManagerInstance::DeletePgImp(page_id_t page_id) -> bool {
  std::scoped_lock<std::mutex> lock(latch_);

  frame_id_t frame_id;
  
  // 检查页面是否当前在缓冲池中
  if (page_table_->Find(page_id, frame_id)) {
    // 无法删除被pin住的页面
    if (pages_[frame_id].GetPinCount() > 0) {
      return false;
    }
    
    // 从缓冲池结构中移除
    page_table_->Remove(page_id);
    replacer_->Remove(frame_id);
    free_list_.push_back(frame_id);

    // 重置页面元数据
    pages_[frame_id].ResetMemory();
    pages_[frame_id].page_id_ = INVALID_PAGE_ID;
    pages_[frame_id].pin_count_ = 0;
    pages_[frame_id].is_dirty_ = false;
  }

  // 始终从磁盘释放页面
  DeallocatePage(page_id);
  return true;
}

auto BufferPoolManagerInstance::AllocatePage() -> page_id_t {
  return next_page_id_++;
}

}  // namespace bustub