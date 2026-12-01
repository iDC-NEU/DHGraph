#include <cstdio>
#include <vector>
#include <iostream>
#include <atomic>
#include <set>
#include <cassert>
#include <cstddef>
#include <cstring>
#include <string>

using VertexId_t = uint64_t;                      // vertex id
using SequenceNumber_t = int64_t;                 // timestamp 
using VertexProperty_t = std::array<char, 8>;    // vertex property
// using VertexProperty_t = std::string;             // vertex property
using VertexOffset_t = uint32_t;                  // vertex address offset_

using EdgeOffset_t = uint32_t;                    // edge address offset_
using Marker_t = bool;      

// using EdgeProperty_t = std::string;               // edge property
using EdgeProperty_t = std::string_view;
using EdgePropertyOffset_t = uint32_t; 

#define INVALID_VERTEX_ID 0xffffff

struct EdgeBody_t {
  VertexId_t dst_;
  SequenceNumber_t seq_;
  EdgePropertyOffset_t prop_pointer_;
  Marker_t marker_;

  EdgeBody_t(VertexId_t dst=INVALID_VERTEX_ID, SequenceNumber_t seq = 0,
             EdgePropertyOffset_t prop_pointer = 0x00, Marker_t marker = false)
      : dst_{dst}, seq_{seq}, prop_pointer_{prop_pointer}, marker_{marker} {}
  
  friend bool operator < (const EdgeBody_t& rhs1, const EdgeBody_t& rhs2) {
    if (rhs1.dst_ < rhs2.dst_) {
        return true;
    } else if (rhs1.dst_ == rhs2.dst_) {
        return rhs1.seq_ > rhs2.seq_; // The newer the time, the higher the front.
    }
    return false;
  }

  // debug
  void print(std::string label = "") const {
    if (label != "")
      printf("print edge information (%s):\n", label.c_str());
      std::cout << "  dst_: " << dst_ << "  seq_: " << seq_ 
                << "  marker_: " << marker_ 
                << "  prop_pointer_: " << prop_pointer_
                << std::endl;
  }
};

class Edge {
public:
  Edge(VertexId_t dst=INVALID_VERTEX_ID, SequenceNumber_t seq = 0,
    Marker_t marker = false, EdgeProperty_t property = "")
      : dst_{dst}, seq_{seq}, marker_{marker}, property_{property} {
        std::cout << "---Edge--1--" << std::endl;
      }

  // Destructor
  ~Edge() {};

  // Copy constructor
  Edge(const Edge& other) {
    dst_ = other.dst_;
    seq_ = other.seq_;
    marker_ = other.marker_;
    property_ = other.property_;
    std::cout << "---Edge--2--" << std::endl;
  }

  // Move constructor
  Edge(Edge&& other) {
    dst_ = std::move(other.dst_);
    seq_ = std::move(other.seq_);
    marker_ = std::move(other.marker_);
    property_ = std::move(other.property_);
    std::cout << "---Edge--3--" << std::endl;
  }

  Edge(EdgeBody_t & other) {
    dst_ = other.dst_;
    seq_ = other.seq_;
    marker_ = other.marker_;
    // property_ = other.prop_pointer_;  // 类型不一样
    property_ = "no get property";
    std::cout << "---Edge--4--" << std::endl;
  }

  void reset() {
    dst_ = INVALID_VERTEX_ID;
    seq_ = 0;
    marker_ = false;
    property_ = "";
  }

  // Copy assignment operator
  Edge& operator=(const Edge& other) {
    if (this != &other) {
      dst_ = other.dst_;
      seq_ = other.seq_;
      marker_ = other.marker_;
      property_ = other.property_;
    }
    std::cout << "---Edge--5--" << std::endl;
    return *this;
  }

  // Move assignment operator
  Edge& operator=(Edge&& other) {
    if (this != &other) {
      dst_ = std::move(other.dst_);
      seq_ = std::move(other.seq_);
      marker_ = std::move(other.marker_);
      property_ = std::move(other.property_);
    }
    return *this;
  }

  // Equality operator
  bool operator==(const Edge& other) const {
    return dst_ == other.dst_;
  }

  // Inequality operator
  bool operator!=(const Edge& other) const {
    return !(*this == other);
  }

  // Used for sorting in the SkipList
  bool operator<(const Edge& rhs) {
    if (dst_ < rhs.dst_) {
    return true;
    } else if (dst_ == rhs.dst_) {
    return seq_ > rhs.seq_; // The newer the time, the higher the front.
    }
    return false;
  }
   friend bool operator < (const Edge& rhs1, const Edge& rhs2) {
        if (rhs1.dst_ < rhs2.dst_) {
            return true;
        } else if (rhs1.dst_ == rhs2.dst_) {
            return rhs1.seq_ > rhs2.seq_; // The newer the time, the higher the front.
        }
        return false;
    }
  // Used for comparison in the merge phase
  bool operator>(const Edge& rhs) {
    if (dst_ > rhs.dst_) {
        return true;
    } else if (dst_ == rhs.dst_) {
        return seq_ < rhs.seq_; // The newer the time, the higher the front.
    }
    return false;
  }

  bool Equal(const Edge& rhs) const {
    return dst_ == rhs.dst_;
  }
  // Used for comparison in lookups
  bool LessThan(const Edge& rhs) {
    if (dst_ < rhs.dst_) {
        return true;
    }
    return false;
  }

  VertexId_t destination() const { return dst_; }
  void set_destination(VertexId_t dst) { dst_ = dst; }

  SequenceNumber_t sequence() const { return seq_; }
  void set_sequence(SequenceNumber_t seq) { seq_ = seq; }

  Marker_t marker() const { return marker_; }
  void set_marker(Marker_t marker) { marker_ = marker; }

  EdgeProperty_t property() const { return property_; }
  void set_property(EdgeProperty_t property) { property_ = property; }

  // Serialize Edge to a buffer
  void Serialize(char* buffer) const {
    memcpy(buffer, this, sizeof(Edge));
  }

  // Deserialize Edge from a buffer
  void Deserialize(const char* buffer) {
    memcpy(this, buffer, sizeof(Edge));
  }

  // Return the size of each outgoing edge that needs to be stored.
  //    include: body
  uint32_t get_body_size() const {
    return sizeof(EdgeBody_t); // + property_.size();
  }

  // Return the size of each outgoing edge that needs to be stored.
  //    include: body + property
  uint32_t propertySize() const {
    return property_.size();
  }

  // debug
  void print(std::string label = "") const {
    if (label != "")
      printf("print edge information (%s):\n", label.c_str());
    std::cout << "  dst_: " << dst_ 
              << "  seq_: " << seq_ 
              << "  marker_: " << marker_ 
              << "  property_: " << property_ << std::endl;
  }

private:
//   VertexId_t src_;
  VertexId_t dst_;
  SequenceNumber_t seq_;
//   EdgeOffset_t prev_pointer_;
  Marker_t marker_;
//   EdgePropertyOffset_t prop_pointer_;
  EdgeProperty_t property_; // In memory, edge properties stay with the edge
};

class B {
private:
  VertexId_t dst_;
  SequenceNumber_t seq_;
//   Marker_t marker_;
  EdgeProperty_t property_; // In memory, edge properties stay with the edge
public:
};

// class Edge {
// private:
//   VertexId_t dst_;
//   SequenceNumber_t seq_;
// //   Marker_t marker_;
//   std::string property_; // In memory, edge properties stay with the edge
// public:
// };

struct Node {
    Edge key;
    std::atomic<Node*> next_[1];
    explicit Node(const Edge& k): key(k) {
        std::cout << "---Node--1--" << std::endl;
    }
    explicit Node() {
        std::cout << "---Node--2--" << std::endl;
    }
};

#define  FirstEdgeNum 5
class SkipList{
public:
  const uint16_t kMaxHeight_; // 2
  const uint16_t kBranching_; // 2
  const uint32_t kScaledInverseBranching_; // 4
 
  std::vector<char*> recycle_mem; // 24

  Node* const head_; // 8

  std::atomic<int> max_height_;  // 4
  // Used for optimizing sequential insert patterns.
  Node** prev_; // 8
  int32_t prev_height_;   // 4

  size_t size_; // 8
  size_t property_size_; // 8
  Edge dst_[FirstEdgeNum];
};
// 72B--对齐->80B


class NewEdge {
private:
    Edge dst_[FirstEdgeNum];
    int cnt_=0;
    size_t property_size_ = 0;
    std::set<Edge> *list_;
    bool full_;//判断数组是否装满
};

Node* NewNode(const Edge& key, int height) {
    std::cout << "----new node---" << std::endl;
    char* mem = (char*)malloc(sizeof(Node) 
              + sizeof(std::atomic<Node*>)*(height - 1));
    return new (mem) Node(key);
}

Node* NewNode2(int height) {
    std::cout << "----new node---" << std::endl;
    char* mem = (char*)malloc(sizeof(Node) 
              + sizeof(std::atomic<Node*>)*(height - 1));
    return new (mem) Node();
}

int main() {

    std::cout << "sizeof(B)=" << sizeof(B) << std::endl;

    std::cout << "sizeof(Edge)=" << sizeof(Edge) << std::endl;

    std::cout << "sizeof(NewEdge)=" << sizeof(NewEdge) << std::endl;

    std::cout << "sizeof(std::string)=" << sizeof(std::string) << std::endl;

    std::cout << "sizeof(SkipList)=" << sizeof(SkipList) << std::endl;

    std::vector<char*> recycle_mem;
    std::cout << "  sizeof(recycle_mem)=" << sizeof(recycle_mem) << std::endl;

    Node* head_;
    std::cout << "  sizeof(head_)=" << sizeof(head_) << std::endl;

    std::atomic<int> max_height_; 
    std::cout << "  sizeof(max_height_)=" << sizeof(max_height_) << std::endl;

    Node** prev_;
    std::cout << "  sizeof(prev_)=" << sizeof(prev_) << std::endl;
   
   
    std::cout << "-------" << std::endl;
    std::string str;
    std::cout << "sizeof(str)=" << sizeof(str) << std::endl;

    int height = 3;
    char* mem = (char*)malloc(sizeof(Node) 
              + sizeof(std::atomic<Node*>)*(height - 1));
    int mem_size = sizeof(Node) 
              + sizeof(std::atomic<Node*>)*(height - 1);
    std::cout << "mem_size=" << mem_size << std::endl;
    std::cout << "sizeof(std::atomic<Node*>)=" << sizeof(std::atomic<Node*>) << std::endl;

    // 改进的跳表: 小于<5时就是单链表，当超过5时，建立跳表.

    std::cout << "------------------------" << std::endl;

    Node* x;
    VertexId_t dst = 1;
    SequenceNumber_t seq = 2; 
    Marker_t marker = 0; 
    const EdgeProperty_t property = "abc";
{
    Edge key(dst, seq, marker, property);
    x = NewNode(key, height);
    x->key.print();
    // x->key = key;
}
    std::cout << "------------------------" << std::endl;
{
    // Edge key(dst, seq, marker, property);
    x = NewNode2(height);
    Edge& key = x->key;
    key.set_destination(dst);
    key.set_sequence(seq); 
    key.set_marker(marker);
    key.set_property(property);
    x->key.print();

}
    std::cout << "------------------------" << std::endl;
{
    Node dst_[1];
    Node* x = dst_ + 0;
    x->key.set_destination(dst);
    x->key.set_sequence(seq); 
    x->key.set_marker(marker);
    x->key.set_property(property);
    x->key.print();
}

    return 0;
}
