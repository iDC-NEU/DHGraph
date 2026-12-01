//
// Created by lwh on 2023/5/12.
//
#include <iostream>
#include "include/edge.h"
#include <MemTable.h>
#include "MemTable.cpp"
int main(int argc, char *argv[])
{
    lsmgraph::MemTable *a = new lsmgraph::MemTable();
    a->put_edge(lsmgraph::Edge(1,2,1,0,0,0,"1-2"));
    a->put_edge(lsmgraph::Edge(1,3,1,0,0,0,"1-3"));
    a->put_edge(lsmgraph::Edge(1,4,1,0,0,0,"1-4"));
    a->put_edge(lsmgraph::Edge(2,4,1,0,0,0,"2-4"));
    a->put_edge(lsmgraph::Edge(2,5,1,0,0,0,"2-5"));
    a->put_edge(lsmgraph::Edge(2,6,1,0,0,0,"2-6"));
    a->put_edge(lsmgraph::Edge(1,6,1,0,0,0,"1-6"));
    std::cout<<a->get(1,2)<<std::endl;
    std::cout<<a->get(1,3)<<std::endl;
    std::cout<<a->get(1,4)<<std::endl;
    std::cout<<a->get(2,5)<<std::endl;
    std::cout<<a->get(2,6)<<std::endl;
    std::cout<<a->get(2,4)<<std::endl;
    std::cout<<a->get(1,5)<<std::endl;
    std::cout<<a->get(1,6)<<std::endl;
    a->put_edge(lsmgraph::Edge(1,6,2,0,0,0,"1-6late"));
    std::cout<<a->get(1,6)<<std::endl;
}