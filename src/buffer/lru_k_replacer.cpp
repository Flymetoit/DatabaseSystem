#include "buffer/lru_k_replacer.h"
#include <stdexcept>
#include "common/exception.h"

namespace bustub {

LRUKReplacer::LRUKReplacer(size_t num_frames, size_t k) : replacer_size_(num_frames), k_(k) {}

auto LRUKReplacer::Evict(frame_id_t *frame_id) -> bool {
  std::scoped_lock<std::mutex> lock(latch_);

  frame_id_t history_victim = 0;
  bool found_history_victim = false;
  size_t earliest_ts = std::numeric_limits<size_t>::max();

  // 1. 查找 "history list" (访问次数 < k) 中的受害者
  //    根据策略，这些帧的 k-distance 视为 +inf
  //    在这些 +inf 帧中，我们选择具有最早时间戳 (即最早访问时间) 的帧
  //    node.history_.back() 存储的是该帧的最早访问时间戳
  for (frame_id_t fid : history_list_) {
    const auto &node = node_store_.at(fid);
    if (node.history_.back() < earliest_ts) {
      earliest_ts = node.history_.back();
      history_victim = fid;
      found_history_victim = true;
    }
  }

  // 2. 如果在 "history list" 中找到受害者，驱逐它
  if (found_history_victim) {
    *frame_id = history_victim;
    history_list_.erase(history_list_map_[history_victim]);
    history_list_map_.erase(history_victim);
    node_store_.erase(history_victim);  // 根据要求，"移除帧的访问历史"
    curr_size_--;
    return true;
  }

  // 3. 查找 "cache list" (访问次数 >= k) 中的受害者
  //    这些帧的 k-distance 是有限值
  //    我们选择具有最大 k-distance (即第k次访问时间戳最早) 的帧
  //    由于历史列表最多为k，back() 存储的是第k次访问的时间戳
  frame_id_t cache_victim = 0;
  bool found_cache_victim = false;
  size_t max_k_dist = 0;

  for (frame_id_t fid : cache_list_) {
    const auto &node = node_store_.at(fid);
    size_t k_ts = node.history_.back();  // 第k次访问的时间戳
    size_t k_dist = current_timestamp_ - k_ts;
    if (k_dist > max_k_dist) {
      max_k_dist = k_dist;
      cache_victim = fid;
      found_cache_victim = true;
    }
  }

  // 4. 如果在 "cache list" 中找到受害者，驱逐它
  if (found_cache_victim) {
    *frame_id = cache_victim;
    cache_list_.erase(cache_list_map_[cache_victim]);
    cache_list_map_.erase(cache_victim);
    node_store_.erase(cache_victim);  // "移除帧的访问历史"
    curr_size_--;
    return true;
  }

  // 5. 没有找到可驱逐的帧
  return false;
}

void LRUKReplacer::RecordAccess(frame_id_t frame_id) {
  std::scoped_lock<std::mutex> lock(latch_);

  // 检查 frame_id 是否有效 (不应超过 replacer_size_)
  if (frame_id >= static_cast<frame_id_t>(replacer_size_)) {
    throw std::invalid_argument("Invalid frame_id: out of range");
  }

  // 更新全局时间戳
  current_timestamp_++;

  // 获取帧节点，如果不存在则创建新条目
  auto &node = node_store_[frame_id];  
  size_t old_history_size = node.history_.size();

  // 记录当前访问时间
  node.history_.push_front(current_timestamp_);
  // 保持历史记录列表大小不超过 k
  if (old_history_size >= k_) {
    node.history_.pop_back();  
  }

  // 如果帧是可驱逐的，并且刚刚达到 k 次访问，
  // 将其从 history_list 移动到 cache_list
  if (node.is_evictable_ && old_history_size < k_ && node.history_.size() == k_) {
    auto it = history_list_map_.find(frame_id);
    if (it != history_list_map_.end()) {
      // 从 history list 移除
      history_list_.erase(it->second);
      history_list_map_.erase(it);

      // 添加到 cache list (O(1) 插入到头部即可，Evict 时会 O(N) 扫描)
      cache_list_.push_front(frame_id);
      cache_list_map_[frame_id] = cache_list_.begin();
    }
  }
}

void LRUKReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {
  std::scoped_lock<std::mutex> lock(latch_);

  // 检查 frame_id 是否有效
  if (frame_id >= static_cast<frame_id_t>(replacer_size_)) {
    throw std::invalid_argument("Invalid frame_id: out of range");
  }

  // 如果节点不存在 (即 RecordAccess 从未被调用过)，直接返回
  auto node_it = node_store_.find(frame_id);
  if (node_it == node_store_.end()) {
    return;
  }

  auto &node = node_it->second;

  // 如果状态没有改变，则无需操作
  if (node.is_evictable_ == set_evictable) {
    return;
  }

  node.is_evictable_ = set_evictable;

  if (set_evictable) {
    // 从 non-evictable 变为 evictable
    // 增加可驱逐帧的计数
    curr_size_++;
    // 根据访问次数，添加到 history_list 或 cache_list
    if (node.history_.size() < k_) {
      history_list_.push_front(frame_id);
      history_list_map_[frame_id] = history_list_.begin();
    } else {
      cache_list_.push_front(frame_id);
      cache_list_map_[frame_id] = cache_list_.begin();
    }
  } else {
    // 从 evictable 变为 non-evictable
    // 减少可驱逐帧的计数
    curr_size_--;
    // 从它当前所在的 (history_list 或 cache_list) 列表中移除
    if (history_list_map_.count(frame_id)) {
      history_list_.erase(history_list_map_[frame_id]);
      history_list_map_.erase(frame_id);
    } else if (cache_list_map_.count(frame_id)) {
      cache_list_.erase(cache_list_map_[frame_id]);
      cache_list_map_.erase(frame_id);
    }
  }
}

void LRUKReplacer::Remove(frame_id_t frame_id) {
  std::scoped_lock<std::mutex> lock(latch_);

  // 检查 frame_id 是否有效
  if (frame_id >= static_cast<frame_id_t>(replacer_size_)) {
    throw std::invalid_argument("Invalid frame_id: out of range");
  }

  // 如果帧未找到 (例如，已被驱逐或从未访问过)，直接返回
  auto node_it = node_store_.find(frame_id);
  if (node_it == node_store_.end()) {
    return;
  }

  // 根据头文件要求，不能对 non-evictable 帧调用 Remove
  if (!node_it->second.is_evictable_) {
    BUSTUB_ASSERT(false, "Remove called on a non-evictable frame");
  }

  // 帧是可驱逐的，从它所在的列表中移除
  if (history_list_map_.count(frame_id)) {
    history_list_.erase(history_list_map_[frame_id]);
    history_list_map_.erase(frame_id);
  } else if (cache_list_map_.count(frame_id)) {
    cache_list_.erase(cache_list_map_[frame_id]);
    cache_list_map_.erase(frame_id);
  }

  // 从 node_store_ 中彻底删除帧及其访问历史
  node_store_.erase(node_it);
  // 减少可驱逐帧的计数
  curr_size_--;
}

auto LRUKReplacer::Size() -> size_t {
  std::scoped_lock<std::mutex> lock(latch_);
  // 返回可驱逐帧的数量
  return curr_size_;
}

}  // namespace bustub